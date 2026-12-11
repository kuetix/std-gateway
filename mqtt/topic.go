package mqtt

import "strings"

// ActiveMQ's MQTT transport maps topic levels onto its own destination syntax:
//
//	a/b/c   <->  a.b.c
//	+       <->  *   (one level)
//	#       <->  >   (this and everything below)
//
// so an MQTT client and a STOMP/AMQP/REST client meet on the same topic.

// toBroker converts a topic or filter. ok is false for a filter the broker cannot express.
func toBroker(t string, filter bool) (string, bool) {
	if t == "" {
		return "", false
	}
	levels := strings.Split(t, "/")
	for i, l := range levels {
		switch {
		case l == "+":
			if !filter {
				return "", false
			}
			levels[i] = "*"
		case l == "#":
			if !filter || i != len(levels)-1 {
				return "", false
			}
			levels[i] = ">"
		case strings.ContainsAny(l, "+#.*>"):
			return "", false // a level may not hold a wildcard, or a character that means something to the broker
		}
	}
	return strings.Join(levels, "."), true
}

func fromBroker(name string) string { return strings.ReplaceAll(name, ".", "/") }
