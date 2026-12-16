package task

import "slices"

var transitions = map[State][]State{
	Pending:   {Scheduled},
	Scheduled: {Scheduled, Running, Failed},
	Running:   {Running, Scheduled, Completed, Failed},
	Completed: {},
	Failed:    {Scheduled},
}

func ValidStateTransition(src, dst State) bool {
	return slices.Contains(transitions[src], dst)
}

func (s State) String() string {
	switch s {
	case Pending:
		return "Pending"
	case Scheduled:
		return "Scheduled"
	case Running:
		return "Running"
	case Completed:
		return "Completed"
	case Failed:
		return "Failed"
	default:
		return "Unknown"
	}
}
