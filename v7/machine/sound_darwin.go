package machine

/*
#cgo LDFLAGS: -framework CoreAudio -framework CoreFoundation
#include <CoreAudio/CoreAudio.h>
#include <stdint.h>
#include <unistd.h>

static OSStatus myce_sound_changed(AudioObjectID object, UInt32 n, const AudioObjectPropertyAddress *a, void *fd) {
	char b = 0;
	(void)write((int)(intptr_t)fd, &b, 1); // a full pipe already holds a wake-up
	return 0;
}

static OSStatus myce_sound_listen(AudioObjectID object, AudioObjectPropertyAddress a, int fd) {
	return AudioObjectAddPropertyListener(object, &a, myce_sound_changed, (void *)(intptr_t)fd);
}
*/
import "C"

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unsafe"
)

const (
	soundPath = support + "/sound.json"
	chime     = "StartupMute"
	chimeOff  = "%01"
)

// control is one mute switch or volume of an output. Element 0 is the whole
// output and the others are its channels.
type control struct {
	Mute    bool    `json:"mute,omitempty"`
	Element uint32  `json:"element"`
	Value   float32 `json:"value"`
}

func (c control) silent() bool { return c.Value == c.silence() }

func (c control) silence() float32 {
	if c.Mute {
		return 1
	}
	return 0
}

func (c control) address() C.AudioObjectPropertyAddress {
	selector := C.AudioObjectPropertySelector(C.kAudioDevicePropertyVolumeScalar)
	if c.Mute {
		selector = C.kAudioDevicePropertyMute
	}
	return C.AudioObjectPropertyAddress{selector, C.kAudioObjectPropertyScopeOutput, C.AudioObjectPropertyElement(c.Element)}
}

type output struct {
	id       C.AudioObjectID
	UID      string `json:"uid"`
	name     string
	channels uint32
	Controls []control `json:"controls"`
}

// silent needs the whole output, or each of its channels, muted or at zero.
func (o output) silent() bool {
	quiet := map[uint32]bool{}
	for _, c := range o.Controls {
		quiet[c.Element] = quiet[c.Element] || c.silent()
	}
	for n := uint32(1); n <= o.channels; n++ {
		if !quiet[0] && !quiet[n] {
			return false
		}
	}
	return true
}

// silence turns every control down, so the next change to one of them still
// makes no sound. Programs keep playing into the output.
func (o output) silence() {
	for i, c := range o.Controls {
		if !c.silent() {
			o.Controls[i].Value = c.silence()
			o.set(o.Controls[i])
		}
	}
}

func (o output) set(c control) error {
	if c.Mute {
		v := C.UInt32(c.Value)
		return setProperty(o.id, c.address(), unsafe.Pointer(&v), C.UInt32(unsafe.Sizeof(v)))
	}
	v := C.Float32(c.Value)
	return setProperty(o.id, c.address(), unsafe.Pointer(&v), C.UInt32(unsafe.Sizeof(v)))
}

func setProperty(id C.AudioObjectID, a C.AudioObjectPropertyAddress, data unsafe.Pointer, size C.UInt32) error {
	if status := C.AudioObjectSetPropertyData(id, &a, 0, nil, size, data); status != 0 {
		return fmt.Errorf("CoreAudio rejected the setting (%d)", status)
	}
	return nil
}

func global(selector C.AudioObjectPropertySelector) C.AudioObjectPropertyAddress {
	return C.AudioObjectPropertyAddress{selector, C.kAudioObjectPropertyScopeGlobal, C.kAudioObjectPropertyElementMain}
}

// property reads one fixed-size value; ok is false when the object has none.
func property[T any](id C.AudioObjectID, a C.AudioObjectPropertyAddress) (v T, ok bool) {
	size := C.UInt32(unsafe.Sizeof(v))
	ok = C.AudioObjectGetPropertyData(id, &a, 0, nil, &size, unsafe.Pointer(&v)) == 0
	return v, ok
}

func soundText(id C.AudioObjectID, selector C.AudioObjectPropertySelector) string {
	s, ok := property[C.CFStringRef](id, global(selector))
	if !ok || s == 0 {
		return ""
	}
	defer C.CFRelease(C.CFTypeRef(s))
	buf := make([]byte, 1024)
	if C.CFStringGetCString(s, (*C.char)(unsafe.Pointer(&buf[0])), C.CFIndex(len(buf)), C.kCFStringEncodingUTF8) == 0 {
		return ""
	}
	return C.GoString((*C.char)(unsafe.Pointer(&buf[0])))
}

// outputs lists everything that can make sound, in use or not. A virtual
// device has no speaker of its own.
func outputs() ([]output, error) {
	list, size := global(C.kAudioHardwarePropertyDevices), C.UInt32(0)
	if status := C.AudioObjectGetPropertyDataSize(C.kAudioObjectSystemObject, &list, 0, nil, &size); status != 0 {
		return nil, fmt.Errorf("macOS did not list the sound outputs: %d", int(status))
	}
	if size == 0 {
		return nil, nil
	}
	ids := make([]C.AudioObjectID, size/C.UInt32(unsafe.Sizeof(C.AudioObjectID(0))))
	if status := C.AudioObjectGetPropertyData(C.kAudioObjectSystemObject, &list, 0, nil, &size, unsafe.Pointer(&ids[0])); status != 0 {
		return nil, fmt.Errorf("macOS did not list the sound outputs: %d", int(status))
	}
	var out []output
	for _, id := range ids[:size/C.UInt32(unsafe.Sizeof(ids[0]))] {
		switch transport, _ := property[C.UInt32](id, global(C.kAudioDevicePropertyTransportType)); transport {
		case C.kAudioDeviceTransportTypeVirtual, C.kAudioDeviceTransportTypeAggregate, C.kAudioDeviceTransportTypeAutoAggregate:
			continue
		}
		o := output{id: id, channels: channels(id)}
		if o.channels == 0 {
			continue
		}
		o.UID, o.name = soundText(id, C.kAudioDevicePropertyDeviceUID), soundText(id, C.kAudioObjectPropertyName)
		for element := uint32(0); element <= o.channels; element++ {
			for _, mute := range []bool{true, false} {
				c := control{Mute: mute, Element: element}
				a, settable := c.address(), C.Boolean(0)
				if C.AudioObjectHasProperty(id, &a) == 0 || C.AudioObjectIsPropertySettable(id, &a, &settable) != 0 || settable == 0 {
					continue
				}
				if mute {
					v, ok := property[C.UInt32](id, a)
					if !ok {
						continue
					}
					c.Value = float32(v)
				} else {
					v, ok := property[C.Float32](id, a)
					if !ok {
						continue
					}
					c.Value = float32(v)
				}
				o.Controls = append(o.Controls, c)
			}
		}
		out = append(out, o)
	}
	return out, nil
}

func channels(id C.AudioObjectID) uint32 {
	a := C.AudioObjectPropertyAddress{C.kAudioDevicePropertyStreamConfiguration, C.kAudioObjectPropertyScopeOutput, C.kAudioObjectPropertyElementMain}
	size := C.UInt32(0)
	if C.AudioObjectGetPropertyDataSize(id, &a, 0, nil, &size) != 0 || size < C.UInt32(unsafe.Sizeof(C.AudioBufferList{})) {
		return 0
	}
	data := make([]uint64, size/8+1) // aligned for the pointers inside
	list := (*C.AudioBufferList)(unsafe.Pointer(&data[0]))
	if C.AudioObjectGetPropertyData(id, &a, 0, nil, &size, unsafe.Pointer(list)) != 0 {
		return 0
	}
	n := uint32(0)
	for _, b := range unsafe.Slice(&list.mBuffers[0], int(list.mNumberBuffers)) {
		n += uint32(b.mNumberChannels)
	}
	return n
}

var defaultOutputs = []C.AudioObjectPropertySelector{C.kAudioHardwarePropertyDefaultOutputDevice, C.kAudioHardwarePropertyDefaultSystemOutputDevice}

// silenceOutputs turns every output down. Some displays have no volume; sound
// meant for one of those goes to an output that is silent instead.
func silenceOutputs() error {
	list, err := outputs()
	if err != nil {
		return err
	}
	quiet, loud := C.AudioObjectID(0), map[C.AudioObjectID]string{}
	for _, o := range list {
		o.silence()
		if !o.silent() {
			loud[o.id] = o.name
		} else if quiet == 0 {
			quiet = o.id
		}
	}
	for _, selector := range defaultOutputs {
		id, _ := property[C.AudioObjectID](C.kAudioObjectSystemObject, global(selector))
		if _, ok := loud[id]; ok && quiet != 0 {
			setProperty(C.kAudioObjectSystemObject, global(selector), unsafe.Pointer(&quiet), C.UInt32(unsafe.Sizeof(quiet)))
		}
	}
	return nil
}

func checkOutputs() error {
	list, err := outputs()
	if err != nil {
		return err
	}
	return audible(list)
}

func audible(list []output) error {
	var loud, fixed []string
	for _, o := range list {
		if o.silent() {
			continue
		}
		if len(o.Controls) == 0 {
			fixed = append(fixed, o.name)
		} else {
			loud = append(loud, o.name)
		}
	}
	if len(loud) > 0 {
		return errors.New(strings.Join(loud, ", ") + " can make sound")
	}
	if len(fixed) > 0 {
		return advisory("macOS cannot mute " + strings.Join(fixed, ", ") + "; use the device's own controls if needed")
	}
	return nil
}

func checkSound(ctx context.Context) error {
	if chimeSetting(ctx) != chimeOff {
		return errors.New("the startup chime is on")
	}
	return checkOutputs()
}

func repairSound(ctx context.Context) error {
	if _, err := run(ctx, "/usr/sbin/nvram", chime+"="+chimeOff); err != nil {
		return err
	}
	return silenceOutputs()
}

func chimeSetting(ctx context.Context) string {
	out, _ := run(ctx, "/usr/sbin/nvram", chime) // fails when it was never set
	value, _ := strings.CutPrefix(out, chime+"\t")
	if value == out {
		return ""
	}
	return value
}

// KeepSilent undoes any change that lets a dedicated Mac make sound, as soon
// as macOS reports it. The worker runs it because it is always there; the
// helper's checks cover the moments it isn't.
func KeepSilent(ctx context.Context) error {
	return keepSilent(ctx, func() bool {
		data, err := os.ReadFile(recordPath)
		var record Record
		return err == nil && json.Unmarshal(data, &record) == nil && !record.Releasing
	})
}

func keepSilent(ctx context.Context, dedicated func() bool) error {
	// The listeners last as long as the process, and so does the pipe.
	var fds [2]int
	if err := syscall.Pipe(fds[:]); err != nil {
		return err
	}
	for _, fd := range fds {
		syscall.CloseOnExec(fd)
		if err := syscall.SetNonblock(fd, true); err != nil {
			return err
		}
	}
	changes := os.NewFile(uintptr(fds[0]), "sound changes")
	stop := context.AfterFunc(ctx, func() { changes.SetReadDeadline(time.Now()) })
	defer stop()
	listen := func(id C.AudioObjectID, a C.AudioObjectPropertyAddress) error {
		if status := C.myce_sound_listen(id, a, C.int(fds[1])); status != 0 {
			return fmt.Errorf("macOS refused to report sound changes: %d", int(status))
		}
		return nil
	}
	for _, selector := range append([]C.AudioObjectPropertySelector{C.kAudioHardwarePropertyDevices, C.kAudioHardwarePropertyServiceRestarted}, defaultOutputs...) {
		if err := listen(C.kAudioObjectSystemObject, global(selector)); err != nil {
			return err
		}
	}
	heard := map[C.AudioObjectID]string{}
	buf := make([]byte, 4096)
	for {
		// An output can go away at any point here. macOS reports that too, and
		// the helper's check names what still makes sound.
		list, _ := outputs()
		for _, o := range list {
			if heard[o.id] == o.UID {
				continue
			}
			var err error
			for _, c := range o.Controls {
				err = errors.Join(err, listen(o.id, c.address()))
			}
			if err == nil {
				heard[o.id] = o.UID
			}
		}
		if dedicated() {
			_ = silenceOutputs()
		}
		time.Sleep(50 * time.Millisecond) // one pass answers a burst of changes
		if _, err := changes.Read(buf); err != nil {
			return errors.Join(ctx.Err(), err)
		}
	}
}

// soundBefore is how the Mac sounded before it was dedicated.
type soundBefore struct {
	Chime   string   `json:"chime,omitempty"`
	Outputs []output `json:"outputs"`
	// Defaults are the outputs for sound and for alerts.
	Defaults []string `json:"defaults"`
}

func captureSound(ctx context.Context) (string, error) {
	list, err := outputs()
	if err != nil {
		return "", err
	}
	was := soundBefore{Chime: chimeSetting(ctx), Outputs: list}
	for _, selector := range defaultOutputs {
		id, _ := property[C.AudioObjectID](C.kAudioObjectSystemObject, global(selector))
		was.Defaults = append(was.Defaults, soundText(id, C.kAudioDevicePropertyDeviceUID))
	}
	data, err := json.Marshal(was)
	return string(data), err
}

func restoreSound(ctx context.Context, recorded string, out io.Writer) error {
	data := []byte(recorded)
	if recorded == "" {
		// Older releases wrote the audio settings in a companion file.
		var err error
		data, err = os.ReadFile(soundPath)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
	}
	var was soundBefore
	if err := json.Unmarshal(data, &was); err != nil {
		return err
	}
	chimeSetting := undoSetting{chime, "startup chime", func() (string, error) {
		return chimeSetting(ctx), nil
	}, func(before string) error {
		if before == "" {
			_, err := run(ctx, "/usr/sbin/nvram", "-d", chime)
			return err
		}
		_, err := run(ctx, "/usr/sbin/nvram", chime+"="+before)
		return err
	}}
	if err := errors.Join(compareRestore(chimeSetting, undoValue{was.Chime, chimeOff}, out), restoreOutputs(was, out)); err != nil {
		return err
	}
	if recorded == "" {
		return removeIfPresent(soundPath)
	}
	return nil
}

func (o output) readControl(c control) (string, error) {
	addr := c.address()
	if c.Mute {
		if value, ok := property[C.UInt32](o.id, addr); ok {
			return strconv.FormatUint(uint64(value), 10), nil
		}
	} else if value, ok := property[C.Float32](o.id, addr); ok {
		return soundValue(float32(value)), nil
	}
	return "", errors.New("macOS did not report the current sound control")
}

func soundValue(value float32) string {
	return strconv.FormatFloat(float64(value), 'g', -1, 32)
}

func restoreOutputs(was soundBefore, out io.Writer) error {
	list, err := outputs()
	if err != nil {
		return err
	}
	byUID := make(map[string]output, len(list))
	for _, o := range list {
		byUID[o.UID] = o
	}
	var errs []error
	for _, previous := range was.Outputs {
		o, present := byUID[previous.UID]
		if !present {
			if len(previous.Controls) != 0 {
				fmt.Fprintf(out, "Sound output %q is unavailable. If it returns, set its volume in System Settings > Sound.\n", previous.UID)
			}
			continue
		}
		for _, c := range previous.Controls {
			if c.silent() {
				continue
			}
			setting := undoSetting{name: "sound on " + o.name,
				read:  func() (string, error) { return o.readControl(c) },
				write: func(string) error { return o.set(c) }}
			errs = append(errs, compareRestore(setting, undoValue{soundValue(c.Value), soundValue(c.silence())}, out))
		}
	}
	for i, uid := range was.Defaults {
		if i < len(defaultOutputs) && uid != "" && uid != soundText(C.kAudioObjectSystemObject, defaultOutputs[i]) {
			fmt.Fprintln(out, "Left the current sound routing in place. Choose outputs for sound and alerts in System Settings > Sound.")
			break
		}
	}
	return errors.Join(errs...)
}
