package myce

import (
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// ClientAuthority resolves queue access and retains private configuration paths.
type ClientAuthority struct {
	Config, Joining string
	WorkerName      string
}

func (authority *ClientAuthority) Client(address, token string) (Client, error) {
	client, err := authority.resolve(address, token)
	if err != nil {
		return client, err
	}
	// A dev session's token reaches only its own queue, and its queue receives
	// only that token (#1270). Neither fleet nor dev authority crosses over.
	if queue, token, ok := devSessionQueue(); ok && queue != "" && token != "" && (client.Token == token) != (strings.TrimRight(client.URL, "/") == queue) {
		if client.HTTP != nil {
			client.HTTP.CloseIdleConnections()
		}
		return Client{}, errors.New("inside myce dev, commands use only the dev session queue and its token")
	}
	return client, nil
}

// devSessionQueue reports a `myce dev -- COMMAND` session and the queue it
// exported.
func devSessionQueue() (queue, token string, ok bool) {
	if os.Getenv("MYCE_DEV_SESSION_ROOT") == "" {
		return "", "", false
	}
	return strings.TrimRight(os.Getenv("MYCE_QUEUE"), "/"), os.Getenv("MYCE_TOKEN"), true
}

func (authority *ClientAuthority) resolve(address, token string) (Client, error) {
	if path := os.Getenv("MYCE_PROJECT_TOKEN_FILE"); path != "" {
		var err error
		token, err = readScopedCredentialFile(path)
		if err != nil {
			return Client{}, err
		}
	}
	if IsScopedQueueCredential(token) {
		// An explicitly scoped client must never fall back to an installed
		// joining file, which carries fleet authority.
		if address == "" {
			return Client{}, errors.New("set MYCE_QUEUE when using a scoped queue credential")
		}
		return directQueueClient(address, token)
	}
	config, joining := authority.Config, authority.Joining
	explicitAddress := address != ""
	if strings.Contains(address, ",") {
		if _, _, dev := devSessionQueue(); joining != "" || dev {
			return Client{}, errors.New("a queue endpoint list requires fleet credentials outside joining or dev authority")
		}
		if config == "" && token != "" {
			return directQueueClient(address, token)
		}
	}
	if queue, sessionToken, ok := devSessionQueue(); ok && config == "" && joining == "" {
		// The dev session outranks installed fleet authority: never read the
		// installed config, joining file or fleet token here (#1270).
		if address == "" {
			address = queue
		}
		if token == "" {
			token = sessionToken
		}
	} else if config != "" || joining == "" {
		paths := []string{config}
		if config == "" {
			home, err := os.UserHomeDir()
			if err != nil {
				return Client{}, err
			}
			paths = []string{filepath.Join(home, ".local", "share", "mycelium", "worker", "config.json"), filepath.Join(home, ".local", "share", "mycelium", "queue", "config.json")}
		}
		var saved ServiceConfig
		for i, path := range paths {
			c, err := ReadServiceConfig(path)
			if err == nil {
				saved = c
				if c.Role == "worker" {
					authority.WorkerName = c.Name
				}
				authority.Config, err = filepath.Abs(path)
				if err != nil {
					return Client{}, err
				}
				break
			}
			if config == "" && token != "" && os.IsNotExist(err) {
				continue // Explicit credentials still support an uninstalled dev client.
			}
			if !os.IsNotExist(err) || i == len(paths)-1 {
				return Client{}, errors.New("cannot read installed config; use --config, --joining-file or MYCE_QUEUE/MYCE_TOKEN")
			}
		}
		if joining == "" {
			joining = saved.JoiningFile
		}
		if joining == "" && token == "" {
			var err error
			if saved.EnvironmentFile != "" {
				var queue string
				token, queue, err = ReadFleetEnvironment(saved.EnvironmentFile)
				if address == "" {
					address = queue
				}
			} else {
				token, err = ReadServiceToken(saved)
			}
			if err != nil {
				return Client{}, errors.New("cannot read installed queue credentials")
			}
		}
		if address == "" {
			address = saved.Queue
		}
	}
	if joining != "" {
		if strings.Contains(address, ",") {
			return Client{}, errors.New("a queue endpoint list requires fleet credentials outside joining or dev authority")
		}
		var err error
		authority.Joining, err = filepath.Abs(joining)
		if err != nil {
			return Client{}, err
		}
		invitation, err := ReadInvitation(authority.Joining)
		if err != nil {
			return Client{}, errors.New("cannot read private joining authority")
		}
		if !explicitAddress {
			saved := invitation.SavedJoiningAddress(authority.Joining)
			if address == "" || saved != invitation.Address {
				address = saved
			}
		}
		client, err := invitation.Client(address)
		return client.WithProgressWatch(), err
	}
	if address == "" {
		address = "http://127.0.0.1:7331"
	}
	return directQueueClient(address, token)
}

// Queue progress, not a fixed timeout, bounds each control call under load.
func directQueueClient(address, token string) (Client, error) {
	if strings.Contains(address, ",") {
		client, err := NewMultiEndpointClient(address, token)
		return client.WithProgressWatch(), err
	}
	u, err := url.Parse(address)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") ||
		u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return Client{}, errors.New("queue must be an HTTP(S) URL without credentials, query or fragment")
	}
	if token == "" {
		return Client{}, errors.New("queue credential is missing")
	}
	return Client{URL: address, Token: token}.WithProgressWatch(), nil
}

// OwnerClient preserves installed certificate trust for writes. It supports
// the configured HTTP endpoint and requires provisioned trust for HTTPS.
func (authority *ClientAuthority) OwnerClient(address, token string) (Client, error) {
	if strings.Contains(address, ",") {
		return Client{}, &HTTPError{Status: 403, Code: "owner_authority_unavailable", Message: "owner operations require the installed queue authority"}
	}
	client, err := authority.Client(address, token)
	if err != nil {
		return Client{}, &HTTPError{Status: 403, Code: "owner_authority_unavailable", Message: "cannot resolve owner authority; run on the queue host with --config <installed-queue-config>"}
	}
	endpoint, _ := url.Parse(client.URL)
	if endpoint != nil && endpoint.Scheme == "https" && client.HTTP == nil {
		return Client{}, &HTTPError{Status: 403, Code: "owner_authority_unpinned", Message: "HTTPS owner authority requires installed certificate trust; restore the pinned installation"}
	}
	return client, nil
}

func readScopedCredentialFile(path string) (string, error) {
	invalid := errors.New("cannot read scoped queue credential from a private regular MYCE_PROJECT_TOKEN_FILE")
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return "", invalid
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > 256 {
		return "", invalid
	}
	data, err := io.ReadAll(io.LimitReader(file, 256))
	token := strings.TrimSpace(string(data))
	if err != nil || !IsScopedQueueCredential(token) {
		return "", invalid
	}
	return token, nil
}

// ForegroundWorkerClient uses the authority the operator supplied to a
// foreground worker. Installed workers resolve their saved authority instead.
func ForegroundWorkerClient(address, token, joining string, addressExplicit bool) (Client, error) {
	if joining != "" {
		invite, err := ReadInvitation(joining)
		if err != nil {
			return Client{}, err
		}
		if !addressExplicit {
			address = invite.Address
		}
		return invite.Client(address)
	}
	if address == "" {
		address = "http://127.0.0.1:7331"
	}
	return Client{URL: address, Token: token}, nil
}

// StatusLocal adds queue and worker identifiers from local configuration to
// a client's status view.
func (authority ClientAuthority) StatusLocal(address string) *CompactLocal {
	local := &CompactLocal{}
	if !strings.Contains(address, ",") {
		local.Queue = strings.TrimRight(queueDisplayURL(address), "/")
	}
	if authority.Config != "" {
		if config, err := ReadServiceConfig(authority.Config); err == nil && config.Role == "worker" {
			local.Host = config.HostID
		}
	}
	return local
}

// queueDisplayURL strips private URL components from a display copy.
func queueDisplayURL(address string) string {
	u, err := url.Parse(address)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return ""
	}
	u.User = nil
	u.RawQuery, u.Fragment, u.RawFragment = "", "", ""
	u.ForceQuery = false
	return u.String()
}
