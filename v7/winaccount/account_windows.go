// Package winaccount owns the MSI-provisioned local identity for native jobs.
package winaccount

import (
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"
	"golang.org/x/sys/windows/registry"
)

const keyPath = `SOFTWARE\MyceliumWindowsRunner`

var (
	netapi         = windows.NewLazySystemDLL("netapi32.dll")
	addUser        = netapi.NewProc("NetUserAdd")
	deleteUser     = netapi.NewProc("NetUserDel")
	addGroupMember = netapi.NewProc("NetLocalGroupAddMembers")
	createKey      = windows.NewLazySystemDLL("advapi32.dll").NewProc("RegCreateKeyExW")
)

type Credentials struct {
	Name, Password string
	SID            *windows.SID
}

func Load() (Credentials, error) {
	key, err := registry.OpenKey(registry.LOCAL_MACHINE, keyPath, registry.QUERY_VALUE|registry.WOW64_64KEY)
	if err != nil {
		return Credentials{}, fmt.Errorf("open the MSI's Windows runner account; install Mycelium for this user: %w", err)
	}
	defer key.Close()
	name, _, err := key.GetStringValue("User")
	if err != nil {
		return Credentials{}, err
	}
	password, _, err := key.GetStringValue("Password")
	if err != nil {
		return Credentials{}, err
	}
	identity, _, err := key.GetStringValue("SID")
	if err != nil {
		return Credentials{}, err
	}
	sid, err := windows.StringToSid(identity)
	return Credentials{Name: name, Password: password, SID: sid}, err
}

// Install is a deferred, elevated MSI action. The credential is generated
// here and written directly to a key only the installing user and SYSTEM
// can read. It never passes through MSI properties, logs, or child argv.
func Install(owner, product string) (err error) {
	sid, err := windows.StringToSid(owner)
	if err != nil {
		return err
	}
	sd, err := windows.SecurityDescriptorFromString("D:P(A;;KA;;;SY)(A;;KA;;;BA)(A;;KR;;;" + sid.String() + ")")
	if err != nil {
		return err
	}
	sa := windows.SecurityAttributes{Length: uint32(unsafe.Sizeof(windows.SecurityAttributes{})), SecurityDescriptor: sd}
	var key registry.Key
	var disposition uint32
	code, _, _ := createKey.Call(uintptr(registry.LOCAL_MACHINE), uintptr(unsafe.Pointer(windows.StringToUTF16Ptr(keyPath))),
		0, 0, 0, registry.ALL_ACCESS|registry.WOW64_64KEY, uintptr(unsafe.Pointer(&sa)),
		uintptr(unsafe.Pointer(&key)), uintptr(unsafe.Pointer(&disposition)))
	if code != 0 {
		return windows.Errno(code)
	}
	defer key.Close()
	if disposition != 1 { // REG_CREATED_NEW_KEY
		return errors.New("a Mycelium runner account is already registered")
	}
	defer func() {
		if err != nil {
			_ = registry.DeleteKey(registry.LOCAL_MACHINE, keyPath)
		}
	}()

	name := "myce-" + strings.ToLower(rand.Text()[:12])
	password := "M9!" + rand.Text()
	if err := createLocalUser(name, password); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, removeLocalUser(name))
		}
	}()
	account, _, _, err := lookupLocalUser(name)
	if err != nil {
		return err
	}
	if err := addToUsers(account); err != nil {
		return err
	}
	for keyName, value := range map[string]string{"User": name, "Password": password, "SID": account.String(), "InstallProduct": product} {
		if err := key.SetStringValue(keyName, value); err != nil {
			return err
		}
	}
	return nil
}

func Remove(product string) error {
	if product != "" {
		key, err := registry.OpenKey(registry.LOCAL_MACHINE, keyPath, registry.QUERY_VALUE|registry.WOW64_64KEY)
		if errors.Is(err, registry.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		installed, _, err := key.GetStringValue("InstallProduct")
		key.Close()
		if err != nil || installed != product {
			return nil
		}
	}
	creds, err := Load()
	if errors.Is(err, registry.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	sid, _, _, err := lookupLocalUser(creds.Name)
	switch {
	case errors.Is(err, windows.ERROR_NONE_MAPPED):
	case err != nil:
		return err
	case !sid.Equals(creds.SID):
		return errors.New("the local account no longer matches the Mycelium installer")
	default:
		if err := removeLocalUser(creds.Name); err != nil {
			return err
		}
	}
	return registry.DeleteKey(registry.LOCAL_MACHINE, keyPath)
}

func lookupLocalUser(name string) (*windows.SID, string, uint32, error) {
	computer, err := windows.ComputerName()
	if err != nil {
		return nil, "", 0, err
	}
	return windows.LookupSID("", computer+`\`+name)
}

type userInfo1 struct {
	name, password         *uint16
	passwordAge, privilege uint32
	home, comment          *uint16
	flags                  uint32
	script                 *uint16
}

func createLocalUser(name, password string) error {
	info := userInfo1{
		name: windows.StringToUTF16Ptr(name), password: windows.StringToUTF16Ptr(password),
		privilege: 1, // USER_PRIV_USER
		comment:   windows.StringToUTF16Ptr("Mycelium native job runner"),
		flags:     0x0201 | 0x10000, // UF_NORMAL_ACCOUNT | UF_SCRIPT | UF_DONT_EXPIRE_PASSWD
	}
	code, _, _ := addUser.Call(0, 1, uintptr(unsafe.Pointer(&info)), 0)
	if code != 0 {
		return fmt.Errorf("create local runner user: %w", windows.Errno(code))
	}
	return nil
}

func addToUsers(sid *windows.SID) error {
	group, err := windows.CreateWellKnownSid(windows.WinBuiltinUsersSid)
	if err != nil {
		return err
	}
	name, _, _, err := group.LookupAccount("")
	if err != nil {
		return err
	}
	code, _, _ := addGroupMember.Call(0, uintptr(unsafe.Pointer(windows.StringToUTF16Ptr(name))),
		0, uintptr(unsafe.Pointer(&sid)), 1)
	if code != 0 && code != uintptr(windows.ERROR_MEMBER_IN_ALIAS) {
		return fmt.Errorf("grant local runner standard-user membership: %w", windows.Errno(code))
	}
	return nil
}

func removeLocalUser(name string) error {
	code, _, _ := deleteUser.Call(0, uintptr(unsafe.Pointer(windows.StringToUTF16Ptr(name))))
	if code != 0 && code != 2221 { // NERR_UserNotFound
		return fmt.Errorf("delete local runner user: %w", windows.Errno(code))
	}
	return nil
}
