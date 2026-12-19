package broadcast

type BroadcastMessage struct {
	Value int
}

type Broadcast struct {
	Message BroadcastMessage
	To      []string
}
