//go:build windows

package cpa

import (
	"fmt"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

type winCliproxyBuffer struct {
	ptr    unsafe.Pointer
	length uintptr
}

type winCliproxyHostAPI struct {
	abiVersion uint32
	_          uint32
	hostCtx    uintptr
	call       uintptr
	freeBuffer uintptr
}

type winCliproxyPluginAPI struct {
	abiVersion uint32
	_          uint32
	call       uintptr
	freeBuffer uintptr
	shutdown   uintptr
}

var (
	winMockHostCallCB = syscall.NewCallback(func(ctx, method, req, reqLen, resp uintptr) uintptr {
		return 0
	})
	winMockHostFreeCB = syscall.NewCallback(func(ptr, length uintptr) uintptr {
		return 0
	})
)

// CallSharedLibraryABI loads a compiled Windows plugin DLL via LoadLibrary, initializes the C ABI v1 interface,
// invokes one method with payload, shuts down the plugin cleanly, and returns the JSON response envelope.
func CallSharedLibraryABI(dllPath, method, payload string) (string, error) {
	return CallSharedLibraryABISequence(dllPath, []struct {
		Method  string
		Payload string
	}{{Method: method, Payload: payload}})
}

// CallSharedLibraryABISequence runs a sequence of C ABI v1 calls against a single initialized plugin DLL lifecycle.
func CallSharedLibraryABISequence(dllPath string, calls []struct {
	Method  string
	Payload string
}) (string, error) {
	dll := windows.NewLazyDLL(dllPath)
	if err := dll.Load(); err != nil {
		return "", fmt.Errorf("load plugin DLL %q: %w", dllPath, err)
	}
	initProc := dll.NewProc("cliproxy_plugin_init")
	if err := initProc.Find(); err != nil {
		return "", fmt.Errorf("cliproxy_plugin_init symbol not found: %w", err)
	}
	callProc := dll.NewProc("cliproxyPluginCall")
	if err := callProc.Find(); err != nil {
		return "", fmt.Errorf("cliproxyPluginCall symbol not found: %w", err)
	}
	freeProc := dll.NewProc("cliproxyPluginFree")
	if err := freeProc.Find(); err != nil {
		return "", fmt.Errorf("cliproxyPluginFree symbol not found: %w", err)
	}
	shutdownProc := dll.NewProc("cliproxyPluginShutdown")
	if err := shutdownProc.Find(); err != nil {
		return "", fmt.Errorf("cliproxyPluginShutdown symbol not found: %w", err)
	}

	host := winCliproxyHostAPI{
		abiVersion: 1,
		call:       winMockHostCallCB,
		freeBuffer: winMockHostFreeCB,
	}
	var plugin winCliproxyPluginAPI
	rc, _, _ := initProc.Call(uintptr(unsafe.Pointer(&host)), uintptr(unsafe.Pointer(&plugin)))
	if int32(rc) != 0 || plugin.abiVersion != 1 {
		return "", fmt.Errorf("cliproxy_plugin_init failed (rc=%d, abi=%d)", int32(rc), plugin.abiVersion)
	}
	defer shutdownProc.Call()

	var lastOut string
	for _, item := range calls {
		methodBytes := append([]byte(item.Method), 0)
		payloadBytes := []byte(item.Payload)
		var payloadPtr uintptr
		if len(payloadBytes) > 0 {
			payloadPtr = uintptr(unsafe.Pointer(&payloadBytes[0]))
		}
		var resp winCliproxyBuffer
		callRC, _, _ := callProc.Call(
			uintptr(unsafe.Pointer(&methodBytes[0])),
			payloadPtr,
			uintptr(len(payloadBytes)),
			uintptr(unsafe.Pointer(&resp)),
		)
		if int32(callRC) != 0 {
			return "", fmt.Errorf("cliproxyPluginCall(%s) returned %d", item.Method, int32(callRC))
		}
		if resp.ptr != nil && resp.length > 0 {
			// Copy C-allocated response buffer into Go memory before calling cliproxyPluginFree.
			raw := unsafe.Slice((*byte)(resp.ptr), int(resp.length))
			lastOut = string(raw)
			freeProc.Call(uintptr(resp.ptr), resp.length)
		} else {
			lastOut = ""
		}
	}
	return lastOut, nil
}
