package runtime

import (
	"encoding/binary"
	"errors"
	"fmt"
	goruntime "runtime"
	"unsafe"

	"golang.org/x/sys/windows"
)

var createRestrictedToken = windows.NewLazySystemDLL("advapi32.dll").NewProc("CreateRestrictedToken")

// The second Windows access check must match one of these restricting SIDs.
// Windows and shared tool installations grant access to Everyone or Users.
// The unique attempt SID grants access to its own work. ACLs with only the
// worker user and SYSTEM, including the credential store, match neither.
func restrictedAttemptToken(id []byte) (windows.Token, *windows.SID, error) {
	sid, err := windows.StringToSid(fmt.Sprintf("S-1-5-21-%d-%d-%d-%d",
		binary.LittleEndian.Uint32(id[:4]), binary.LittleEndian.Uint32(id[4:8]),
		binary.LittleEndian.Uint32(id[8:12]), binary.LittleEndian.Uint32(id[12:])))
	if err != nil {
		return 0, nil, err
	}
	restrict := []windows.SIDAndAttributes{{Sid: sid}}
	for _, kind := range []windows.WELL_KNOWN_SID_TYPE{windows.WinWorldSid, windows.WinBuiltinUsersSid} {
		shared, err := windows.CreateWellKnownSid(kind)
		if err != nil {
			return 0, nil, err
		}
		restrict = append(restrict, windows.SIDAndAttributes{Sid: shared})
	}
	var original windows.Token
	const access = windows.TOKEN_DUPLICATE | windows.TOKEN_ASSIGN_PRIMARY | windows.TOKEN_QUERY
	if err := windows.OpenProcessToken(windows.CurrentProcess(), access, &original); err != nil {
		return 0, nil, err
	}
	defer original.Close()

	const disableMaxPrivilege = 1
	var token windows.Token
	ok, _, err := createRestrictedToken.Call(uintptr(original), disableMaxPrivilege, 0, 0, 0, 0,
		uintptr(len(restrict)), uintptr(unsafe.Pointer(&restrict[0])), uintptr(unsafe.Pointer(&token)))
	goruntime.KeepAlive(restrict)
	if ok == 0 {
		return 0, nil, err
	}
	return token, sid, nil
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
	return windows.SetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION,
		nil, nil, dacl, nil)
}
