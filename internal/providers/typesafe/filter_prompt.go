package typesafe

import "event/ingestion-service/internal/providers/claude"

// isEventQuestionID is our own key for the one question asked per post. It is
// never shown to the model; the answer just comes back under it.
const isEventQuestionID = "is_event"

// isEventInstructions is the noul statement. Jev reads instructions literally
// and is weaker on negations, so it is phrased so that a high value means
// "this is an event announcement", with no double negatives.
//
// It mirrors the Claude filterSystemPrompt so the two backends judge the same
// thing, minus the JSON-format rules Jev has no use for.
const isEventInstructions = `โพสต์ Instagram ภาษาไทยนี้เป็นการประกาศหรือโปรโมทงาน event ที่คนทั่วไปไปร่วมได้ และยังไม่จบไปแล้ว`

// isEventCriteria spells out the boundary, because "event" is exactly the kind
// of subtle line the docs recommend criteria for.
var isEventCriteria = map[string]string{
	"true":  "ประกาศงานที่คนทั่วไปไปร่วมได้ เช่น คอนเสิร์ต, เทศกาล, นิทรรศการ, workshop, ตลาด/market, ฉายหนัง, เสวนา/talk",
	"false": "โปรโมทสินค้าหรือโปรโมชั่น, รีวิว, โพสต์ส่วนตัว, ประกาศรับสมัครงาน, สรุปงานที่จบไปแล้ว, โพสต์ขอบคุณผู้ร่วมงาน",
}

// isEventPrompt is the question as one text, so the admin call log can show
// which wording produced a verdict, the same way it does for Claude.
var isEventPrompt = claude.NewPrompt(isEventInstructions +
	"\n\ntrue: " + isEventCriteria["true"] +
	"\nfalse: " + isEventCriteria["false"])
