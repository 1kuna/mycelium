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

func audioIDs() ([]C.AudioObjectID, error) {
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
	return ids[:size/C.UInt32(unsafe.Sizeof(ids[0]))], nil
}

// A virtual device has no speaker of its own.
func outputs() ([]output, error) {
	ids, err := audioIDs()
	if err != nil {
		return nil, err
	}
	var out []output
	for _, id := range ids {
		switch transport, _ := property[C.UInt32](id, global(C.kAudioDevicePropertyTransportType)); transport {
		case C.kAudioDeviceTransportTypeVirtual, C.kAudioDeviceTransportTypeAggregate, C.kAudioDeviceTransportTypeAutoAggregate:
			continue
		}
		o := output{id: id, channels: channels(id)}
		if o.channels == 0 {
			continue
		}
		o.UID, o.name = soundText(id, C.kAudioDevicePropertyDeviceUID), soundText(id, C.kAudioObjectPropertyName)
		if o.UID == "" {
			continue
		}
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

const soundPrefix = "audio/"

func routeSetting(index int, selector C.AudioObjectPropertySelector) undoSetting {
	return undoSetting{fmt.Sprintf("%sroute/%d", soundPrefix, index), []string{"sound output", "alert output"}[index],
		func() (string, error) {
			id, ok := property[C.AudioObjectID](C.kAudioObjectSystemObject, global(selector))
			if ok && id == C.kAudioObjectUnknown {
				return "", nil
			}
			if uid := soundText(id, C.kAudioDevicePropertyDeviceUID); ok && uid != "" {
				return uid, nil
			}
			return "", errors.New("macOS did not report the audio route")
		}, func(uid string) error {
			ids, err := audioIDs()
			if err != nil {
				return err
			}
			for _, id := range ids {
				if soundText(id, C.kAudioDevicePropertyDeviceUID) == uid {
					return setProperty(C.kAudioObjectSystemObject, global(selector), unsafe.Pointer(&id), C.UInt32(unsafe.Sizeof(id)))
				}
			}
			return errors.New("reconnect the original audio output and retry undo")
		}}
}

func controlKey(uid string, c control) string {
	return fmt.Sprintf("%s%t/%d/%s", soundPrefix, c.Mute, c.Element, uid)
}

func (o output) controlSetting(c control) undoSetting {
	return undoSetting{controlKey(o.UID, c), "sound on " + o.name, func() (string, error) {
		if c.Mute {
			if value, ok := property[C.UInt32](o.id, c.address()); ok {
				return soundValue(float32(value)), nil
			}
		} else if value, ok := property[C.Float32](o.id, c.address()); ok {
			return soundValue(float32(value)), nil
		}
		return "", errors.New("macOS did not report the sound control")
	}, func(value string) error {
		v, err := strconv.ParseFloat(value, 32)
		if err != nil {
			return err
		}
		c.Value = float32(v)
		return o.set(c)
	}}
}

func soundValue(value float32) string { return strconv.FormatFloat(float64(value), 'g', -1, 32) }

func (m *mac) repairOutputs() error {
	list, err := outputs()
	if err != nil {
		return err
	}
	var quiet string
	loud := map[string]bool{}
	var errs []error
	for _, o := range list {
		for i, c := range o.Controls {
			if !c.silent() {
				if err := m.applySetting(o.controlSetting(c), soundValue(c.silence())); err != nil {
					errs = append(errs, err)
				} else {
					o.Controls[i].Value = c.silence()
				}
			}
		}
		if !o.silent() {
			loud[o.UID] = true
		} else if quiet == "" {
			quiet = o.UID
		}
	}
	for i, selector := range defaultOutputs {
		route := routeSetting(i, selector)
		current, err := route.read()
		if err != nil {
			errs = append(errs, err)
		} else if quiet != "" && loud[current] {
			errs = append(errs, m.applySetting(route, quiet))
		}
	}
	return errors.Join(errs...)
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

func chimePreference(ctx context.Context) undoSetting {
	return undoSetting{soundPrefix + chime, "startup chime", func() (string, error) {
		return chimeSetting(ctx), nil
	}, func(value string) error {
		if value == "" {
			_, err := run(ctx, "/usr/sbin/nvram", "-d", chime)
			return err
		}
		_, err := run(ctx, "/usr/sbin/nvram", chime+"="+value)
		return err
	}}
}

func (m *mac) repairSound(ctx context.Context) error {
	return errors.Join(m.applySetting(chimePreference(ctx), chimeOff), m.repairOutputs())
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
		if _, err := os.Stat(recordPath); err == nil {
			// The privileged helper checks the record and journals each write
			// under the same lock as setup and undo.
			_, _ = run(ctx, "/usr/bin/sudo", "-n", Helper, Command, "mute")
		}
		time.Sleep(50 * time.Millisecond) // one pass answers a burst of changes
		if _, err := changes.Read(buf); err != nil {
			return errors.Join(ctx.Err(), err)
		}
	}
}

// Older releases saved the original settings in one snapshot.
type soundBefore struct {
	Chime   string   `json:"chime,omitempty"`
	Outputs []output `json:"outputs"`
}

func importSound(ctx context.Context, journal map[string]undoValue) error {
	value, ok := journal[undoSound]
	if !ok {
		return nil
	}
	data := []byte(value.Before)
	if len(data) == 0 {
		var err error
		data, err = os.ReadFile(soundPath)
		if errors.Is(err, os.ErrNotExist) {
			delete(journal, undoSound)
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
	prefs := map[string]undoValue{chimePreference(ctx).key: {Before: was.Chime, Applied: chimeOff}}
	for _, o := range was.Outputs {
		for _, c := range o.Controls {
			if !c.silent() {
				prefs[controlKey(o.UID, c)] = undoValue{Before: soundValue(c.Value), Applied: soundValue(c.silence())}
			}
		}
	}
	for key, pref := range prefs {
		if _, exists := journal[key]; !exists {
			journal[key] = pref
		}
	}
	delete(journal, undoSound)
	journal[soundBackup] = undoValue{}
	return nil
}

// An old worker lacks the lock and may already be inside its mute pass.
// Once the active record has moved, restarting the drained managed service
// ends that pass and the replacement sees no active dedication.
func (m *mac) stopLegacyMute(ctx context.Context) error {
	if !hasAudioEntries(m.Undo) || m.Host == "" {
		return nil
	}
	if _, err := m.asUser(ctx, m.Binary, Command, "sound-journal-supported"); err == nil {
		return nil
	}
	target := "gui/" + m.uid + "/local.mycelium.worker"
	if out, err := run(ctx, "/bin/launchctl", "print", target); err != nil {
		if strings.Contains(out, "Could not find service") || strings.Contains(out, "Could not find domain") {
			return nil
		}
		return err
	}
	_, err := run(ctx, "/bin/launchctl", "kickstart", "-k", target)
	return err
}

func audioSettings(ctx context.Context) ([]undoSetting, error) {
	list, err := outputs()
	if err != nil {
		return nil, err
	}
	settings := []undoSetting{chimePreference(ctx)}
	for i, selector := range defaultOutputs {
		settings = append(settings, routeSetting(i, selector))
	}
	for _, o := range list {
		for _, c := range o.Controls {
			settings = append(settings, o.controlSetting(c))
		}
	}
	return settings, nil
}

func releaseSoundBackup(ctx context.Context, out io.Writer) error {
	if _, err := os.Stat(soundPath); err != nil {
		return err
	}
	journal := map[string]undoValue{undoSound: {}}
	if err := importSound(ctx, journal); err != nil {
		return err
	}
	return restoreAudio(ctx, journal, out, func(key string, apply func(undoValue) error) error {
		if value, ok := journal[key]; ok {
			return apply(value)
		}
		return nil
	})
}

func restoreAudio(ctx context.Context, journal map[string]undoValue, out io.Writer, finish func(string, func(undoValue) error) error) error {
	cleanup := func() error {
		return finish(soundBackup, func(undoValue) error {
			fmt.Fprintln(out, "Older sound backups did not record the applied routes. Check the sound and alert outputs in System Settings > Sound.")
			return removeIfPresent(soundPath)
		})
	}
	if !hasAudioEntries(journal) {
		return cleanup()
	}
	settings, err := audioSettings(ctx)
	if err != nil {
		return err
	}
	found := map[string]bool{}
	var errs []error
	for _, setting := range settings {
		found[setting.key] = true
		errs = append(errs, finish(setting.key, func(value undoValue) error {
			return compareRestore(setting, value, out)
		}))
	}
	for key := range journal {
		if strings.HasPrefix(key, soundPrefix) && !found[key] {
			errs = append(errs, finish(key, func(undoValue) error {
				fmt.Fprintf(out, "Audio control %s is unavailable. If the output returns, check it in System Settings > Sound.\n", key)
				return nil
			}))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	return cleanup()
}

func hasAudioEntries(journal map[string]undoValue) bool {
	for key := range journal {
		if strings.HasPrefix(key, soundPrefix) {
			return true
		}
	}
	return false
}

func printAudio(ctx context.Context, out io.Writer) error {
	settings, err := audioSettings(ctx)
	if err != nil {
		return err
	}
	values := map[string]string{}
	for _, setting := range settings {
		value, err := setting.read()
		if err != nil {
			return err
		}
		values[setting.key] = value
	}
	return json.NewEncoder(out).Encode(values)
}
