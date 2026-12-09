package localfs

import "golang.org/x/sys/windows"

func protectedWindowsDACL(inherit string) (*windows.ACL, error) {
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return nil, err
	}
	// Deny the restricted-code SID even when the job runs as this account.
	// Owner Rights suppresses the owner's implicit ability to rewrite the ACL.
	sd, err := windows.SecurityDescriptorFromString("D:P(D;" + inherit + ";GA;;;RC)(A;" + inherit + ";RC;;;OW)(A;" + inherit + ";GA;;;SY)(A;" + inherit + ";GA;;;" + user.User.Sid.String() + ")")
	if err != nil {
		return nil, err
	}
	dacl, _, err := sd.DACL()
	return dacl, err
}

func ProtectWindowsData(dir string) error {
	dacl, err := protectedWindowsDACL("OICI")
	if err != nil {
		return err
	}
	return windows.SetNamedSecurityInfo(dir, windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, dacl, nil)
}

func ProtectWindowsProcess() error {
	dacl, err := protectedWindowsDACL("")
	if err != nil {
		return err
	}
	return windows.SetSecurityInfo(windows.CurrentProcess(), windows.SE_KERNEL_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, dacl, nil)
}
