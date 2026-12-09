package runtime

import (
	"errors"
	"unsafe"

	"golang.org/x/sys/windows"
)

const securityCapabilitiesAttribute = 0x00020009

var userenv = windows.NewLazySystemDLL("userenv.dll")
var createAppContainer = userenv.NewProc("CreateAppContainerProfile")
var deleteAppContainer = userenv.NewProc("DeleteAppContainerProfile")

type securityCapabilities struct {
	SID             *windows.SID
	Capabilities    *windows.SIDAndAttributes
	Count, Reserved uint32
}

func sandboxProfile(id string) (*windows.SID, func(), error) {
	name := windows.StringToUTF16Ptr("Mycelium.Attempt." + id)
	var sid *windows.SID
	result, _, _ := createAppContainer.Call(uintptr(unsafe.Pointer(name)), uintptr(unsafe.Pointer(name)),
		uintptr(unsafe.Pointer(name)), 0, 0, uintptr(unsafe.Pointer(&sid)))
	if result != 0 {
		return nil, nil, windows.Errno(result)
	}
	return sid, func() { deleteAppContainer.Call(uintptr(unsafe.Pointer(name))) }, nil
}

func grantAttempt(path string, sid *windows.SID) error {
	const inherit = windows.SUB_CONTAINERS_AND_OBJECTS_INHERIT
	security, err := windows.GetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return err
	}
	dacl, _, err := security.DACL()
	if err != nil {
		return err
	}
	if dacl == nil {
		return errors.New("the attempt storage has no access control list")
	}
	dacl, err = windows.ACLFromEntries([]windows.EXPLICIT_ACCESS{{
		AccessPermissions: windows.FILE_GENERIC_READ | windows.FILE_GENERIC_WRITE | windows.FILE_GENERIC_EXECUTE | windows.DELETE,
		AccessMode:        windows.GRANT_ACCESS,
		Inheritance:       inherit,
		Trustee:           windows.TRUSTEE{TrusteeForm: windows.TRUSTEE_IS_SID, TrusteeType: windows.TRUSTEE_IS_UNKNOWN, TrusteeValue: windows.TrusteeValueFromSID(sid)},
	}}, dacl)
	if err != nil {
		return err
	}
	label, err := windows.SecurityDescriptorFromString("S:(ML;OICI;NW;;;LW)")
	if err != nil {
		return err
	}
	sacl, _, err := label.SACL()
	if err != nil {
		return err
	}
	return windows.SetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION|windows.LABEL_SECURITY_INFORMATION,
		nil, nil, dacl, sacl)
}
