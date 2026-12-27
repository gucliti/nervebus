package bus

import "time"

// PresenceMaxAge is the in-memory presence lease TTL kept in bridge process memory.
const PresenceMaxAge = 180 * time.Second
