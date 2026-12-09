package localfs

import (
	"fmt"

	"golang.org/x/sys/windows"
)

func protectedWindowsDACL(inherit, deny string) (*windows.ACL, error) {
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return nil, err
	}
	// Deny the restricted-code SID even when the job runs as this account.
	// Owner Rights suppresses the owner's implicit ability to rewrite the ACL.
	sd, err := windows.SecurityDescriptorFromString("D:P(D;" + inherit + ";" + deny + ";;;RC)(A;" + inherit + ";RC;;;OW)(A;" + inherit + ";GA;;;SY)(A;" + inherit + ";GA;;;" + user.User.Sid.String() + ")")
	if err != nil {
		return nil, err
	}
	dacl, _, err := sd.DACL()
	return dacl, err
}

func ProtectWindowsData(dir string) error {
	// Tools such as Node resolve their working directory one component at a
	// time. Permit traversal and metadata queries while withholding content,
	// directory listing, and every mutation right on worker-owned paths.
	const deleteChild = 0x0040 // FILE_DELETE_CHILD
	const deny = windows.FILE_READ_DATA | windows.FILE_READ_EA | windows.FILE_WRITE_DATA |
		windows.FILE_APPEND_DATA | windows.FILE_WRITE_EA | windows.FILE_WRITE_ATTRIBUTES |
		deleteChild | windows.DELETE | windows.WRITE_DAC | windows.WRITE_OWNER
	dacl, err := protectedWindowsDACL("OICI", fmt.Sprintf("0x%x", deny))
	if err != nil {
		return err
	}
	return windows.SetNamedSecurityInfo(dir, windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, dacl, nil)
}

func ProtectWindowsProcess() error {
	dacl, err := protectedWindowsDACL("", "GA")
	if err != nil {
		return err
	}
	return windows.SetSecurityInfo(windows.CurrentProcess(), windows.SE_KERNEL_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, dacl, nil)
}
