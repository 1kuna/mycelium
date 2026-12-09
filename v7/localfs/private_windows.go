package localfs

import (
	"golang.org/x/sys/windows"
)

func protectedWindowsDACL(inherit, extra string) (*windows.ACL, error) {
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return nil, err
	}
	sd, err := windows.SecurityDescriptorFromString("D:P(A;" + inherit + ";RC;;;OW)(A;" + inherit + ";GA;;;SY)(A;" + inherit + ";GA;;;" + user.User.Sid.String() + ")" + extra)
	if err != nil {
		return nil, err
	}
	dacl, _, err := sd.DACL()
	return dacl, err
}

func ProtectWindowsData(dir string) error {
	// Allow tools under the runner account to resolve path components
	// (execute/traverse, read attributes, synchronize). Only the worker
	// can list the directory, read its files, or change it.
	dacl, err := protectedWindowsDACL("OICI", "(A;CI;0x1000a0;;;AU)")
	if err != nil {
		return err
	}
	return windows.SetNamedSecurityInfo(dir, windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, dacl, nil)
}

func ProtectWindowsProcess() error {
	dacl, err := protectedWindowsDACL("", "")
	if err != nil {
		return err
	}
	return windows.SetSecurityInfo(windows.CurrentProcess(), windows.SE_KERNEL_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, dacl, nil)
}
