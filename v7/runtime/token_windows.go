package runtime

import (
	"encoding/binary"
	"fmt"
	goruntime "runtime"
	"unsafe"

	"golang.org/x/sys/windows"
)

var createRestrictedToken = windows.NewLazySystemDLL("advapi32.dll").NewProc("CreateRestrictedToken")

// Win32's default ACL for a child stdio pipe grants write access to its
// owner. Match that owner while filtering administrative rights and
// denying restricted code access to private Mycelium objects.
func restrictedAttemptToken(id []byte) (windows.Token, *windows.SID, error) {
	sid, err := windows.StringToSid(fmt.Sprintf("S-1-5-21-%d-%d-%d-%d",
		binary.LittleEndian.Uint32(id[:4]), binary.LittleEndian.Uint32(id[4:8]),
		binary.LittleEndian.Uint32(id[8:12]), binary.LittleEndian.Uint32(id[12:])))
	if err != nil {
		return 0, nil, err
	}
	restrict := []windows.SIDAndAttributes{{Sid: sid}}
	for _, kind := range []windows.WELL_KNOWN_SID_TYPE{windows.WinWorldSid, windows.WinBuiltinUsersSid, windows.WinRestrictedCodeSid} {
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
	restrict = append(restrict, windows.SIDAndAttributes{Sid: user.User.Sid})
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

	const disableMaxPrivilege, luaToken = 1, 4
	var token windows.Token
	ok, _, err := createRestrictedToken.Call(uintptr(original), disableMaxPrivilege|luaToken, 0, 0, 0, 0,
		uintptr(len(restrict)), uintptr(unsafe.Pointer(&restrict[0])), uintptr(unsafe.Pointer(&token)))
	goruntime.KeepAlive(restrict)
	if ok == 0 {
		return 0, nil, err
	}
	owner := user.User.Sid
	err = windows.SetTokenInformation(token, windows.TokenOwner, (*byte)(unsafe.Pointer(&owner)), uint32(unsafe.Sizeof(owner)))
	goruntime.KeepAlive(user)
	if err != nil {
		token.Close()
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
	if err == nil {
		// Ordinary Windows tools need medium-integrity file and IPC objects.
		// The filtered token strips administrative access even if the worker
		// itself was launched elevated. The attempt is always in a Job Object.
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
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return err
	}
	const deleteChild = 0x0040 // FILE_DELETE_CHILD
	const access = windows.FILE_GENERIC_READ | windows.FILE_GENERIC_WRITE | windows.FILE_GENERIC_EXECUTE | windows.DELETE | deleteChild
	// The normal check grants this account access through Authenticated
	// Users. That SID is absent from the restricted check, where only this
	// attempt's SID grants access. An account ACE would let sibling jobs in.
	acl, err := windows.SecurityDescriptorFromString(fmt.Sprintf(
		"D:P(A;OICI;RC;;;OW)(A;OICI;FA;;;SY)(XA;OICI;FA;;;AU;(Member_of {SID(%s)}))(A;OICI;0x%x;;;%s)",
		user.User.Sid, access, sid))
	if err != nil {
		return err
	}
	dacl, _, err := acl.DACL()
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
