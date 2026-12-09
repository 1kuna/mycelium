package runtime

import (
	"encoding/binary"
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
	for _, kind := range []windows.WELL_KNOWN_SID_TYPE{windows.WinWorldSid, windows.WinBuiltinUsersSid, windows.WinRestrictedCodeSid, windows.WinCreatorOwnerSid} {
		shared, err := windows.CreateWellKnownSid(kind)
		if err != nil {
			return 0, nil, err
		}
		restrict = append(restrict, windows.SIDAndAttributes{Sid: shared})
	}
	var original windows.Token
	const access = windows.TOKEN_DUPLICATE | windows.TOKEN_ASSIGN_PRIMARY | windows.TOKEN_QUERY | windows.TOKEN_ADJUST_DEFAULT
	if err := windows.OpenProcessToken(windows.CurrentProcess(), access, &original); err != nil {
		return 0, nil, err
	}
	defer original.Close()
	user, err := original.GetTokenUser()
	if err != nil {
		return 0, nil, err
	}
	groups, err := original.GetTokenGroups()
	if err != nil {
		return 0, nil, err
	}
	for _, group := range groups.AllGroups() {
		// Session-local Windows objects (including the process bootstrap's
		// named objects) use the logon SID, not the account SID.
		if group.Attributes&windows.SE_GROUP_LOGON_ID == windows.SE_GROUP_LOGON_ID {
			restrict = append(restrict, windows.SIDAndAttributes{Sid: group.Sid})
			break
		}
	}

	const disableMaxPrivilege = 1
	var token windows.Token
	ok, _, err := createRestrictedToken.Call(uintptr(original), disableMaxPrivilege, 0, 0, 0, 0,
		uintptr(len(restrict)), uintptr(unsafe.Pointer(&restrict[0])), uintptr(unsafe.Pointer(&token)))
	goruntime.KeepAlive(restrict)
	if ok == 0 {
		return 0, nil, err
	}
	// Children must be able to open kernel objects they create. A default
	// ACL containing only the Windows account would fail the second check.
	dacl, err := windows.ACLFromEntries([]windows.EXPLICIT_ACCESS{
		accessEntry(user.User.Sid, windows.GENERIC_ALL, 0),
		accessEntry(sid, windows.GENERIC_ALL, 0),
	}, nil)
	if err == nil {
		err = windows.SetTokenInformation(token, windows.TokenDefaultDacl, (*byte)(unsafe.Pointer(&dacl)), uint32(unsafe.Sizeof(dacl)))
	}
	// Ordinary Win32 tools open shared kernel objects to set up child I/O.
	// Use medium integrity so those operations can pass the mandatory check.
	// The restricting SID check still gates private files and worker objects.
	if err == nil {
		var medium *windows.SID
		medium, err = windows.CreateWellKnownSid(windows.WinMediumLabelSid)
		if err == nil {
			label := windows.Tokenmandatorylabel{Label: windows.SIDAndAttributes{Sid: medium, Attributes: windows.SE_GROUP_INTEGRITY}}
			err = windows.SetTokenInformation(token, windows.TokenIntegrityLevel, (*byte)(unsafe.Pointer(&label)), label.Size())
			goruntime.KeepAlive(medium)
		}
	}
	if err != nil {
		token.Close()
		return 0, nil, err
	}
	return token, sid, nil
}

func grantAttempt(path string, sid *windows.SID) error {
	const inherit = windows.SUB_CONTAINERS_AND_OBJECTS_INHERIT
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return err
	}
	system, err := windows.CreateWellKnownSid(windows.WinLocalSystemSid)
	if err != nil {
		return err
	}
	const deleteChild = 0x0040 // FILE_DELETE_CHILD
	const access = windows.FILE_GENERIC_READ | windows.FILE_GENERIC_WRITE | windows.FILE_GENERIC_EXECUTE | windows.DELETE | deleteChild
	dacl, err := windows.ACLFromEntries([]windows.EXPLICIT_ACCESS{
		accessEntry(user.User.Sid, windows.GENERIC_ALL, inherit),
		accessEntry(system, windows.GENERIC_ALL, inherit),
		accessEntry(sid, access, inherit),
	}, nil)
	if err != nil {
		return err
	}
	return windows.SetNamedSecurityInfo(path, windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, dacl, nil)
}

func accessEntry(sid *windows.SID, access, inherit uint32) windows.EXPLICIT_ACCESS {
	return windows.EXPLICIT_ACCESS{
		AccessPermissions: windows.ACCESS_MASK(access),
		AccessMode:        windows.GRANT_ACCESS,
		Inheritance:       inherit,
		Trustee:           windows.TRUSTEE{TrusteeForm: windows.TRUSTEE_IS_SID, TrusteeType: windows.TRUSTEE_IS_UNKNOWN, TrusteeValue: windows.TrusteeValueFromSID(sid)},
	}
}
