//
// Created by mylove21@163.com on 2025/09/11.
//

#include <IOKit/pwr_mgt/IOPMLib.h>
#include <IOKit/IOMessage.h>
#include <CoreFoundation/CoreFoundation.h>
#include <stdatomic.h>

#define SYS_SLEEP   1
#define CLAM_CLOSED 2

extern void printGoLog(int, char *);

static CFRunLoopRef g_runLoop = NULL;
static IONotificationPortRef g_notifier = NULL;
static io_object_t g_notifierObj = 0;
static io_connect_t g_rootPort = MACH_PORT_NULL;
static atomic_int g_powerState = 0;

int get_power_state() { return atomic_load(&g_powerState); }

static int isClamshellClosed() {
    io_registry_entry_t rootDomain = IORegistryEntryFromPath(kIOMainPortDefault, kIOPowerPlane ":/IOPowerConnection/IOPMrootDomain");
    if (!rootDomain) {
        printGoLog(3, "get IOPMrootDomain error");
        return -1;
    }
    CFTypeRef val = IORegistryEntryCreateCFProperty(rootDomain, CFSTR("AppleClamshellState"), kCFAllocatorDefault, 0);
    IOObjectRelease(rootDomain);

    if (!val) {
        printGoLog(3, "get AppleClamshellState error");
        return -1;
    }

    int closed = 0;	// 开盖
    if (CFGetTypeID(val) == CFBooleanGetTypeID() && CFBooleanGetValue((CFBooleanRef)val)) closed = 1; // 合盖
    CFRelease(val);
    return closed;
}

static void sleepCallback(void *refCon, io_service_t service, natural_t messageType, void *messageArgument) {
    if (messageType == kIOMessageCanSystemSleep) {
        IOAllowPowerChange(g_rootPort, (intptr_t)messageArgument);
    } else if (messageType == kIOMessageSystemWillSleep) {
        int closed = isClamshellClosed();
        if (closed == 1) {
            atomic_store(&g_powerState, SYS_SLEEP | CLAM_CLOSED);
        } else {
            atomic_store(&g_powerState, SYS_SLEEP);
        }
        IOAllowPowerChange(g_rootPort, (intptr_t)messageArgument);
    } else if (messageType == kIOMessageSystemHasPoweredOn) {
        int closed = isClamshellClosed();
        if (closed == 1) {
            atomic_store(&g_powerState, CLAM_CLOSED);
        } else {
            atomic_store(&g_powerState, 0);
        }
    }
}

void listen_power_event() {
    g_rootPort = IORegisterForSystemPower(NULL, &g_notifier, sleepCallback, &g_notifierObj);
    if (g_rootPort == MACH_PORT_NULL) {
        printGoLog(3, "register system power events error");
        return;
    }

    CFRunLoopRef rl = CFRunLoopGetCurrent();
    CFRetain(rl);
    g_runLoop = rl;

    CFRunLoopSourceRef rlSrc = IONotificationPortGetRunLoopSource(g_notifier);
    CFRunLoopAddSource(rl, rlSrc, kCFRunLoopDefaultMode);

    printGoLog(1, "listening system power events");
    CFRunLoopRun();
}

static inline void stopListen() {
    IODeregisterForSystemPower(&g_notifierObj);
    IOServiceClose(g_rootPort);
    IONotificationPortDestroy(g_notifier);

    CFRunLoopStop(g_runLoop);
    CFRelease(g_runLoop);

    g_rootPort = MACH_PORT_NULL;
}

void stop_listen_power_event() {
    if (g_rootPort == MACH_PORT_NULL) return;

    CFRetain(g_runLoop);
    CFRunLoopPerformBlock(g_runLoop, kCFRunLoopDefaultMode, ^{
        stopListen();
        CFRelease(g_runLoop);
    });
    CFRunLoopWakeUp(g_runLoop);
}
