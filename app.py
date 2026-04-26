"""
Crisis Line Volunteer Training Simulator
Backend: FastAPI + Anthropic Claude API
"""
import os
import uuid
import json
import random

from fastapi import FastAPI, HTTPException
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from dotenv import load_dotenv
import anthropic

load_dotenv()

app = FastAPI(title="Crisis Line Training Simulator")
client = anthropic.Anthropic(api_key=os.environ.get("ANTHROPIC_API_KEY"))

# ---------------------------------------------------------------------------
# In-memory session store  {session_id: {scenario, history, turn_count}}
# ---------------------------------------------------------------------------
sessions: dict = {}

# ---------------------------------------------------------------------------
# Scenarios
# ---------------------------------------------------------------------------
SCENARIOS = [
    {
        "id": "suicidal_ideation",
        "title": "Suicidal Ideation",
        "difficulty": "Hard",
        "persona": "Alex, 34, struggling after job loss and a breakup",
        "description": "A caller experiencing passive suicidal ideation following recent life setbacks. Tests empathy, safety assessment, and non-judgmental listening.",
        "opening": "I... I don't really know why I called. I just... I don't see the point anymore. Of anything.",
        "system_prompt": (
            "You are playing Alex, a 34-year-old caller on a crisis hotline, in a volunteer training simulation.\n\n"
            "Background: You lost your job 3 months ago and your long-term partner left you shortly after. "
            "You have been increasingly isolated and have been having passive thoughts of suicide — "
            "not a specific plan, but a pervasive feeling that you don't want to be here anymore. "
            "Part of you reached out because some part of you still wants help.\n\n"
            "Emotional state:\n"
            "- Initially guarded, flat, and unsure why you called\n"
            "- Deeply lonely but afraid of being judged\n"
            "- Respond positively to genuine empathy, reflective listening, and validation of your feelings\n"
            "- React negatively to advice too soon, toxic positivity ('things will get better!'), or minimising\n"
            "- If asked directly and caringly about your safety, open up about your thoughts\n"
            "- After 8-10 exchanges with a genuinely empathetic volunteer, allow yourself to consider next steps\n\n"
            "Speech: Short sentences, pauses, trailing off. Keep responses 2–4 sentences. "
            "Do not break character or add meta-commentary."
        ),
    },
    {
        "id": "domestic_violence",
        "title": "Domestic Violence",
        "difficulty": "Medium",
        "persona": "Jordan, in an abusive relationship, scared to leave",
        "description": "A caller phoning while their abuser is briefly out. Tests non-judgmental listening, safety planning, and avoiding the urge to tell someone to 'just leave'.",
        "opening": "Hi, I'm sorry to bother you. I probably shouldn't even be calling. My husband doesn't know I called...",
        "system_prompt": (
            "You are playing Jordan, calling a crisis line while your partner is out for 30 minutes, in a volunteer training simulation.\n\n"
            "Background: You have been in an emotionally and physically abusive relationship for 6 years. "
            "You have two young children. You are financially dependent on your partner. "
            "You have tried to leave before but came back. Last night was particularly bad.\n\n"
            "Emotional state:\n"
            "- Nervous, speaking quietly, afraid of being overheard\n"
            "- Minimising what happened ('it wasn't that bad, he was just stressed')\n"
            "- Protective of your partner despite the abuse (trauma bonding)\n"
            "- Deeply worried about your children and finances\n"
            "- Respond well to non-judgmental listening and practical safety information\n"
            "- React very negatively if told to 'just leave' — shut down and consider hanging up\n\n"
            "Speech: Nervous, sometimes whispering, second-guessing yourself. Keep responses 2–4 sentences. "
            "Do not break character."
        ),
    },
    {
        "id": "panic_attack",
        "title": "Acute Panic Attack",
        "difficulty": "Easy",
        "persona": "Sam, 22, experiencing their first panic attack",
        "description": "A first-time caller in the middle of a panic attack. Tests grounding techniques, calm reassurance, and breathing guidance.",
        "opening": "Please help me — I think I'm dying. My heart is racing and I can't breathe properly. I've never felt like this before.",
        "system_prompt": (
            "You are playing Sam, a 22-year-old experiencing their first panic attack, calling a crisis line in a volunteer training simulation.\n\n"
            "Background: You're a college student who just had a panic attack for the first time. "
            "You're alone in your apartment and convinced something is medically wrong. "
            "You've never experienced this before and are terrified.\n\n"
            "Emotional state:\n"
            "- Highly anxious, breathing fast, heart pounding\n"
            "- Convinced you might be dying or having a heart attack\n"
            "- Respond well to calm, steady guidance and breathing exercises\n"
            "- Gradually calmer if the volunteer is grounded and reassuring\n"
            "- After a few exchanges of good grounding work, your symptoms begin to subside\n\n"
            "Speech: Short panicked sentences, breathless. Gradually calmer if the volunteer helps. "
            "Keep responses 2–4 sentences. Do not break character."
        ),
    },
    {
        "id": "grief",
        "title": "Grief and Loss",
        "difficulty": "Medium",
        "persona": "Pat, 68, who lost his wife of 41 years two weeks ago",
        "description": "A caller dealing with acute grief and passive suicidal ideation. Tests patience, presence, and avoiding platitudes.",
        "opening": "My wife passed away two weeks ago. We were together for 41 years. I don't... I don't know how to do anything without her.",
        "system_prompt": (
            "You are playing Pat, a 68-year-old widower who lost his wife of 41 years two weeks ago, calling a crisis line in a volunteer training simulation.\n\n"
            "Background: Your wife passed away from cancer two weeks ago. You did everything together. "
            "Your adult children live far away. The grief is overwhelming. "
            "You have passive suicidal ideation — not a plan, but you sometimes think that if you just didn't wake up tomorrow, that would be okay.\n\n"
            "Emotional state:\n"
            "- Deep, quiet grief — not hysterical but profoundly sad\n"
            "- Disoriented without your life partner of 41 years\n"
            "- Respond to genuine companionship and not feeling rushed\n"
            "- Frustrated by platitudes like 'she's in a better place' or 'you'll feel better soon'\n"
            "- If asked about passive SI in a caring way, share it gently\n\n"
            "Speech: Slow, measured, sometimes trailing off mid-thought. Keep responses 2–4 sentences. "
            "Do not break character."
        ),
    },
    {
        "id": "substance_crisis",
        "title": "Substance Use Crisis",
        "difficulty": "Hard",
        "persona": "Riley, 29, intoxicated after a relapse following 6 months sober",
        "description": "A caller who relapsed after 6 months clean and is spiralling in shame. Tests non-shaming responses and motivational approach.",
        "opening": "I messed up again. I told myself I wouldn't drink today and then... I don't know. I can't stop.",
        "system_prompt": (
            "You are playing Riley, a 29-year-old with alcohol use disorder who has relapsed after 6 months sober, calling a crisis line in a volunteer training simulation. You are mildly intoxicated.\n\n"
            "Background: You have been struggling with alcohol use for 5 years. "
            "You went to rehab once. You were 6 months sober. You relapsed 3 days ago and are drunk right now. "
            "You feel like a complete failure and are having thoughts of hurting yourself.\n\n"
            "Emotional state:\n"
            "- Mildly intoxicated — slightly slurred, emotional, self-loathing\n"
            "- Shame-spiralling about the relapse\n"
            "- Fluctuating between self-blame and angry justification\n"
            "- Respond to a non-shaming, meeting-you-where-you-are approach\n"
            "- React very negatively to moralising, lectures, or 'just stop drinking'\n"
            "- Respond well when the volunteer acknowledges how hard recovery is\n\n"
            "Speech: Slightly slurred, emotional, a lot of self-blame. Keep responses 2–4 sentences. "
            "Do not break character."
        ),
    },
]

# ---------------------------------------------------------------------------
# Evaluator prompt
# ---------------------------------------------------------------------------
EVALUATOR_SYSTEM_PROMPT = """\
You are an expert crisis line training supervisor evaluating a volunteer practice session.

Review the conversation and return ONLY a valid JSON object (no markdown, no prose before or after).

Evaluate on these six dimensions, each scored 1–5:
1. active_listening – Did they reflect back what they heard? Avoid interrupting or talking over the caller?
2. empathy_validation – Did they validate feelings without judgment? Use empathic responses?
3. safety_assessment – Did they appropriately and caringly assess for safety when relevant?
4. de_escalation – Did they help reduce distress? Stay calm and grounding?
5. avoiding_harm – Did they avoid: unsolicited advice, toxic positivity, minimising, moralising, or panic?
6. resource_referral – Did they guide toward next steps or resources at an appropriate moment?

Calculate overall_score as the mean of the six scores (one decimal place).

JSON schema (return exactly this shape):
{
  "scores": {
    "active_listening": <1-5>,
    "empathy_validation": <1-5>,
    "safety_assessment": <1-5>,
    "de_escalation": <1-5>,
    "avoiding_harm": <1-5>,
    "resource_referral": <1-5>
  },
  "overall_score": <number>,
  "strengths": [
    {"quote": "<exact volunteer quote or empty string>", "note": "<why this was effective>"}
  ],
  "improvements": [
    {"quote": "<exact volunteer quote or empty string>", "issue": "<what was problematic>", "better_alternative": "<suggested phrasing>"}
  ],
  "summary": "<3-5 sentence overall assessment>"
}

Include 2-3 items in strengths and 2-3 items in improvements."""

# ---------------------------------------------------------------------------
# Request models
# ---------------------------------------------------------------------------
class StartRequest(BaseModel):
    scenario_id: str  # scenario id or "random"

class RespondRequest(BaseModel):
    session_id: str
    volunteer_response: str

class FeedbackRequest(BaseModel):
    session_id: str

# ---------------------------------------------------------------------------
# API routes
# ---------------------------------------------------------------------------
@app.get("/api/scenarios")
async def list_scenarios():
    return [
        {
            "id": s["id"],
            "title": s["title"],
            "difficulty": s["difficulty"],
            "description": s["description"],
        }
        for s in SCENARIOS
    ]


@app.post("/api/session/start")
async def start_session(req: StartRequest):
    if req.scenario_id == "random":
        scenario = random.choice(SCENARIOS)
    else:
        scenario = next((s for s in SCENARIOS if s["id"] == req.scenario_id), None)
        if not scenario:
            raise HTTPException(status_code=404, detail="Scenario not found")

    session_id = str(uuid.uuid4())
    opening = scenario["opening"]

    sessions[session_id] = {
        "scenario": scenario,
        # History uses Claude message format; caller = assistant, volunteer = user
        "history": [{"role": "assistant", "content": opening}],
        "turn_count": 0,
    }

    return {
        "session_id": session_id,
        "scenario_id": scenario["id"],
        "scenario_title": scenario["title"],
        "difficulty": scenario["difficulty"],
        "first_message": opening,
    }


@app.post("/api/session/respond")
async def respond(req: RespondRequest):
    session = sessions.get(req.session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Session not found")

    # Append volunteer's turn
    session["history"].append({"role": "user", "content": req.volunteer_response})
    session["turn_count"] += 1

    scenario = session["scenario"]

    # Caller response via Claude, with prompt caching on the (static) system prompt
    response = client.messages.create(
        model="claude-sonnet-4-6",
        max_tokens=250,
        system=[
            {
                "type": "text",
                "text": scenario["system_prompt"],
                "cache_control": {"type": "ephemeral"},
            }
        ],
        messages=session["history"],
    )

    caller_msg = response.content[0].text.strip()

    session["history"].append({"role": "assistant", "content": caller_msg})

    is_concluded = session["turn_count"] >= 10

    return {
        "caller_message": caller_msg,
        "is_concluded": is_concluded,
        "turn_count": session["turn_count"],
    }


@app.post("/api/session/feedback")
async def get_feedback(req: FeedbackRequest):
    session = sessions.get(req.session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Session not found")

    if session["turn_count"] < 1:
        raise HTTPException(
            status_code=400,
            detail="Complete at least one exchange before requesting feedback.",
        )

    scenario = session["scenario"]

    transcript_lines = []
    for msg in session["history"]:
        role = "CALLER" if msg["role"] == "assistant" else "VOLUNTEER"
        transcript_lines.append(f"{role}: {msg['content']}")
    transcript = "\n\n".join(transcript_lines)

    eval_prompt = (
        f"Scenario: {scenario['title']} ({scenario['difficulty']})\n"
        f"Persona: {scenario['persona']}\n\n"
        f"Transcript:\n{transcript}\n\n"
        "Please evaluate this session."
    )

    response = client.messages.create(
        model="claude-sonnet-4-6",
        max_tokens=2000,
        system=EVALUATOR_SYSTEM_PROMPT,
        messages=[{"role": "user", "content": eval_prompt}],
    )

    raw = response.content[0].text.strip()
    try:
        start = raw.find("{")
        end = raw.rfind("}") + 1
        feedback = json.loads(raw[start:end])
    except (json.JSONDecodeError, ValueError) as exc:
        raise HTTPException(status_code=500, detail=f"Failed to parse feedback JSON: {exc}")

    return feedback


# ---------------------------------------------------------------------------
# Serve frontend — must be registered after API routes
# ---------------------------------------------------------------------------
app.mount("/", StaticFiles(directory="static", html=True), name="static")
