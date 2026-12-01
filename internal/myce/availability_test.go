package myce

func idleSignals() OwnerSignals {
	return OwnerSignals{IdleKnown: true, IdleSeconds: 300, Power: "ac", Laptop: true, Heat: "nominal"}
}
