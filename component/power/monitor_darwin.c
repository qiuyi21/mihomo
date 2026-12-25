//go:build darwin && cgo

#include <IOKit/pwr_mgt/IOPMLib.h>
#include <IOKit/IOMessage.h>
#include <IOKit/IOKitLib.h>
#include <CoreFoundation/CoreFoundation.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>

#define POWER_STATE_SLEEP       1
#define POWER_STATE_CLAM_CLOSED 2

#define LIFECYCLE_STOPPED  0
#define LIFECYCLE_STARTING 1
#define LIFECYCLE_RUNNING  2

extern void powerMonitorLog(int level, char *msg);
extern void powerMonitorStateChanged(uint32_t prev, uint32_t curr);

static pthread_mutex_t g_mu = PTHREAD_MUTEX_INITIALIZER;
static int g_lifecycle = LIFECYCLE_STOPPED;
static int g_stopRequested = 0;

static CFRunLoopRef g_runLoop = NULL;
static IONotificationPortRef g_notifier = NULL;
static io_object_t g_sleepNotifierObj = 0;
static io_object_t g_clamshellNotifierObj = 0;
static io_connect_t g_rootPort = MACH_PORT_NULL;
static atomic_uint g_powerState = 0;

static mach_port_t getMainPort(void) {
#if defined(MAC_OS_X_VERSION_12_0) && MAC_OS_X_VERSION_MIN_REQUIRED >= 120000
    return kIOMainPortDefault;
#else
    return MACH_PORT_NULL;
#endif
}

uint32_t power_monitor_get_state(void) {
    return atomic_load(&g_powerState);
}

// Returns 1 if lid is closed, 0 if open or not applicable (e.g. desktop Mac), -1 on lookup error.
static int readClamshellClosed(io_registry_entry_t entry) {
    int releaseEntry = 0;
    if (entry == IO_OBJECT_NULL) {
        entry = IOServiceGetMatchingService(getMainPort(), IOServiceMatching("IOPMrootDomain"));
        if (entry == IO_OBJECT_NULL) {
            return -1;
        }
        releaseEntry = 1;
    }

    CFTypeRef val = IORegistryEntryCreateCFProperty(entry, CFSTR("AppleClamshellState"), kCFAllocatorDefault, 0);
    if (releaseEntry) {
        IOObjectRelease(entry);
    }

    if (val == NULL) {
        // Desktop Macs (iMac, Mac mini, Mac Studio, Mac Pro) do not expose AppleClamshellState.
        return 0;
    }

    int closed = 0;
    if (CFGetTypeID(val) == CFBooleanGetTypeID() && CFBooleanGetValue((CFBooleanRef)val)) {
        closed = 1;
    }
    CFRelease(val);
    return closed;
}

static void updatePowerStateBits(uint32_t setMask, uint32_t clearMask, int notify) {
    uint32_t prev = atomic_load(&g_powerState);
    for (;;) {
        uint32_t next = (prev & ~clearMask) | setMask;
        if (atomic_compare_exchange_weak(&g_powerState, &prev, next)) {
            if (notify && prev != next) {
                powerMonitorStateChanged(prev, next);
            }
            return;
        }
    }
}

static void refreshClamshellBit(io_registry_entry_t entry, int notify) {
    int closed = readClamshellClosed(entry);
    if (closed == 1) {
        updatePowerStateBits(POWER_STATE_CLAM_CLOSED, 0, notify);
    } else if (closed == 0) {
        updatePowerStateBits(0, POWER_STATE_CLAM_CLOSED, notify);
    }
}

static void sleepCallback(void *refCon, io_service_t service, natural_t messageType, void *messageArgument) {
    (void)refCon;
    (void)service;

    switch (messageType) {
    case kIOMessageCanSystemSleep:
        IOAllowPowerChange(g_rootPort, (intptr_t)messageArgument);
        break;

    case kIOMessageSystemWillSleep: {
        int closed = readClamshellClosed(IO_OBJECT_NULL);
        uint32_t setMask = POWER_STATE_SLEEP;
        uint32_t clearMask = 0;
        if (closed == 1) {
            setMask |= POWER_STATE_CLAM_CLOSED;
        } else if (closed == 0) {
            clearMask |= POWER_STATE_CLAM_CLOSED;
        }
        updatePowerStateBits(setMask, clearMask, 1);
        IOAllowPowerChange(g_rootPort, (intptr_t)messageArgument);
        break;
    }

    case kIOMessageSystemWillNotSleep:
    case kIOMessageSystemHasPoweredOn: {
        int closed = readClamshellClosed(IO_OBJECT_NULL);
        uint32_t setMask = 0;
        uint32_t clearMask = POWER_STATE_SLEEP;
        if (closed == 1) {
            setMask |= POWER_STATE_CLAM_CLOSED;
        } else if (closed == 0) {
            clearMask |= POWER_STATE_CLAM_CLOSED;
        }
        updatePowerStateBits(setMask, clearMask, 1);
        break;
    }

    default:
        break;
    }
}

static void clamshellCallback(void *refCon, io_service_t service, uint32_t messageType, void *messageArgument) {
    (void)refCon;
    (void)messageType;
    (void)messageArgument;

    refreshClamshellBit(service, 1);
}

static void runLoopEntryObserver(CFRunLoopObserverRef observer, CFRunLoopActivity activity, void *info) {
    (void)observer;
    (void)activity;
    (void)info;

    CFRunLoopRef rl = CFRunLoopGetCurrent();
    int shouldStop = 0;

    pthread_mutex_lock(&g_mu);
    if (g_stopRequested) {
        shouldStop = 1;
    } else {
        CFRetain(rl);
        g_runLoop = rl;
        g_lifecycle = LIFECYCLE_RUNNING;
    }
    pthread_mutex_unlock(&g_mu);

    if (shouldStop) {
        CFRunLoopStop(rl);
    }
}

// Called synchronously by Go before launching the monitor goroutine to eliminate
// any start-vs-stop race window.
void power_monitor_prepare(void) {
    pthread_mutex_lock(&g_mu);
    g_lifecycle = LIFECYCLE_STARTING;
    g_stopRequested = 0;
    pthread_mutex_unlock(&g_mu);
}

void power_monitor_listen(void) {
    pthread_mutex_lock(&g_mu);
    if (g_stopRequested) {
        g_stopRequested = 0;
        g_lifecycle = LIFECYCLE_STOPPED;
        pthread_mutex_unlock(&g_mu);
        return;
    }
    pthread_mutex_unlock(&g_mu);

    g_rootPort = IORegisterForSystemPower(NULL, &g_notifier, sleepCallback, &g_sleepNotifierObj);
    if (g_rootPort == MACH_PORT_NULL) {
        powerMonitorLog(3, "[Power] register system power events failed");
        pthread_mutex_lock(&g_mu);
        g_stopRequested = 0;
        g_lifecycle = LIFECYCLE_STOPPED;
        pthread_mutex_unlock(&g_mu);
        return;
    }

    io_service_t rootDomain = IOServiceGetMatchingService(getMainPort(), IOServiceMatching("IOPMrootDomain"));
    if (rootDomain != IO_OBJECT_NULL) {
        kern_return_t kr = IOServiceAddInterestNotification(
            g_notifier,
            rootDomain,
            kIOGeneralInterest,
            clamshellCallback,
            NULL,
            &g_clamshellNotifierObj
        );
        if (kr != KERN_SUCCESS) {
            powerMonitorLog(2, "[Power] register clamshell interest notification failed, falling back to sleep/wake checks");
        }
        refreshClamshellBit(rootDomain, 0);
        IOObjectRelease(rootDomain);
    }

    CFRunLoopRef rl = CFRunLoopGetCurrent();
    CFRunLoopSourceRef rlSrc = IONotificationPortGetRunLoopSource(g_notifier);
    CFRunLoopAddSource(rl, rlSrc, kCFRunLoopDefaultMode);

    CFRunLoopObserverRef entryObs = CFRunLoopObserverCreate(
        kCFAllocatorDefault,
        kCFRunLoopEntry,
        false, // one-shot
        0,
        runLoopEntryObserver,
        NULL
    );
    if (entryObs == NULL) {
        powerMonitorLog(3, "[Power] create run loop observer failed");
    } else {
        CFRunLoopAddObserver(rl, entryObs, kCFRunLoopDefaultMode);

        pthread_mutex_lock(&g_mu);
        int stopEarly = g_stopRequested;
        pthread_mutex_unlock(&g_mu);

        if (!stopEarly) {
            powerMonitorLog(1, "[Power] listening macOS sleep and clamshell events");
            CFRunLoopRun();
        }

        CFRunLoopRemoveObserver(rl, entryObs, kCFRunLoopDefaultMode);
        CFRelease(entryObs);
    }

    CFRunLoopRemoveSource(rl, rlSrc, kCFRunLoopDefaultMode);

    // All IOKit deregistration and cleanup happens on the same thread that registered them.
    if (g_clamshellNotifierObj != 0) {
        IOObjectRelease(g_clamshellNotifierObj);
        g_clamshellNotifierObj = 0;
    }
    if (g_sleepNotifierObj != 0) {
        IODeregisterForSystemPower(&g_sleepNotifierObj);
        g_sleepNotifierObj = 0;
    }
    if (g_rootPort != MACH_PORT_NULL) {
        IOServiceClose(g_rootPort);
        g_rootPort = MACH_PORT_NULL;
    }
    if (g_notifier != NULL) {
        IONotificationPortDestroy(g_notifier);
        g_notifier = NULL;
    }

    atomic_store(&g_powerState, 0);

    pthread_mutex_lock(&g_mu);
    if (g_runLoop != NULL) {
        CFRelease(g_runLoop);
        g_runLoop = NULL;
    }
    g_stopRequested = 0;
    g_lifecycle = LIFECYCLE_STOPPED;
    pthread_mutex_unlock(&g_mu);
}

void power_monitor_stop(void) {
    CFRunLoopRef rl = NULL;

    pthread_mutex_lock(&g_mu);
    if (g_lifecycle == LIFECYCLE_STOPPED) {
        pthread_mutex_unlock(&g_mu);
        return;
    }
    g_stopRequested = 1;
    if (g_lifecycle == LIFECYCLE_RUNNING && g_runLoop != NULL) {
        rl = (CFRunLoopRef)CFRetain(g_runLoop);
    }
    pthread_mutex_unlock(&g_mu);

    if (rl != NULL) {
        CFRunLoopStop(rl);
        CFRunLoopWakeUp(rl);
        CFRelease(rl);
    }
}
