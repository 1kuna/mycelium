package shared

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"

	"golang.org/x/sys/windows"
)

const attemptAttr = "MYCELIUM.BOOTSTRAP"

// FILE_FULL_EA_INFORMATION holds one name, its NUL and the token.
func attemptEA(token string) []byte {
	buf := make([]byte, 8+len(attemptAttr)+1+len(token))
	buf[5] = byte(len(attemptAttr))
	binary.LittleEndian.PutUint16(buf[6:], uint16(len(token)))
	copy(buf[8:], attemptAttr)
	copy(buf[9+len(attemptAttr):], token)
	return buf
}

func markAttempt(f *os.File, token string) error {
	buf := attemptEA(token)
	var status windows.IO_STATUS_BLOCK
	return windows.NtSetEaFile(windows.Handle(f.Fd()), &status, &buf[0], uint32(len(buf)))
}

func checkAttempt(f *os.File, token string) error {
	// FILE_GET_EA_INFORMATION selects just our attribute.
	filter := make([]byte, 5+len(attemptAttr)+1)
	filter[4] = byte(len(attemptAttr))
	copy(filter[5:], attemptAttr)
	want := attemptEA(token)
	got := make([]byte, len(want))
	var status windows.IO_STATUS_BLOCK
	if err := windows.NtQueryEaFile(windows.Handle(f.Fd()), &status, &got[0], uint32(len(got)),
		true, &filter[0], uint32(len(filter)), nil, true); err != nil {
		return err
	}
	if !bytes.Equal(got, want) {
		return ErrInvalidBootstrap
	}
	return nil
}

func lockIdentity(f *os.File) (string, error) {
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(windows.Handle(f.Fd()), &info); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x-%x-%x", info.VolumeSerialNumber, info.FileIndexHigh, info.FileIndexLow), nil
}
