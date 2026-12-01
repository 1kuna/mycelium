package main

import "mycelium/internal/myce"

// Reuse installed trust even when credentials are supplied explicitly. A queue override
// changes only the endpoint, never removes installed trust.
func runClient(config, joining, address, token string) (myce.Client, error) {
	authority := myce.ClientAuthority{Config: config, Joining: joining}
	return authority.Client(address, token)
}
