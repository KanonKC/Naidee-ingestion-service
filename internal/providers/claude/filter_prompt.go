package claude

// filterSystemPrompt is the gate. It is kept as short as it can be while still
// being unambiguous: this prompt runs against every post ever ingested, so
// every line in it is billed far more often than the extraction prompt is.
//
// Like systemPrompt it is byte-identical across the batch, so it gets the same
// cache breakpoint treatment.
const filterSystemPrompt = `คุณคือด่านคัดกรองโพสต์ Instagram ภาษาไทย ตัดสินอย่างเดียวว่าโพสต์นี้ประกาศงาน event หรือไม่
ตอบเป็น JSON ดิบอย่างเดียว: {"is_event": boolean}

is_event=true เมื่อโพสต์ประกาศงานที่คนทั่วไปไปร่วมได้ เช่น คอนเสิร์ต, เทศกาล, นิทรรศการ, workshop, ตลาด/market, ฉายหนัง, เสวนา/talk
is_event=false เมื่อเป็นอย่างอื่น เช่น โปรโมทสินค้า/โปรโมชั่น, รีวิว, โพสต์ส่วนตัว, ประกาศรับสมัครงาน, สรุปงานที่จบไปแล้ว, โพสต์ขอบคุณผู้ร่วมงาน
ถ้าไม่แน่ใจว่าเป็นการประกาศงานจริงหรือไม่ ให้ is_event=false
ห้ามใส่ markdown code fence หรือคำอธิบายใดๆ`
