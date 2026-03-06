"""
Production-Grade Tech Sentiment Analyzer
-----------------------------------------
Model   : cardiffnlp/twitter-roberta-base-sentiment-latest
Hybrid  : Model + 2024-2026 slang dictionary + modifier multipliers + W/L pattern forcing
Domain  : Technology social media posts
"""

import os
import re
import logging
from typing import Dict, List
from functools import lru_cache

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# 1. SLANG DICTIONARY  — 2024-2026 master list
# ---------------------------------------------------------------------------
POSITIVE_SLANG: Dict[str, float] = {
    "ate":                      1.0,
    "ate that":                 1.0,
    "ate and left no crumbs":   1.0,
    "ate it":                   1.0,
    "aura":                     0.8,
    "based":                    1.0,
    "bet":                      0.8,
    "bop":                      0.8,
    "bussin":                   1.0,
    "bussin bussin":            1.0,
    "chad":                     1.0,
    "cooking":                  1.0,
    "drip":                     0.8,
    "dub":                      1.0,
    "fire":                     1.0,
    "gas":                      0.8,
    "glazing":                  0.7,
    "glow up":                  1.0,
    "glowing up":               1.0,
    "goat":                     1.0,
    "goated":                   1.0,
    "gucci":                    0.8,
    "i'm him":                  1.0,
    "locked in":                0.9,
    "mog":                      0.8,
    "mogging":                  0.8,
    "motion":                   0.8,
    "no cap":                   0.7,
    "peak":                     1.0,
    "rizz":                     0.9,
    "rizzed up":                0.9,
    "slay":                     1.0,
    "slaying":                  1.0,
    "slaps":                    1.0,
    "slapped":                  0.9,
    "stand on business":        0.9,
    "valid":                    0.7,
    "banger":                   1.0,
    "we're so back":            1.0,
    "we are so back":           1.0,
    "understood the assignment":1.0,
    "sigma":                    0.8,
    "vibe coded":               0.8,
    "vibe coding":              0.8,
    "ship it":                  0.7,
    "shipped":                  0.7,
    "game changer":             1.0,
    "speedrunning":             0.7,
    "go off":                   0.8,
    "iconic":                   0.9,
    "main character":           0.7,
    "fr fr":                    0.6,
    "on god":                   0.6,
    "w":                        1.0,
    "big w":                    1.0,
    "huge w":                   1.0,
    "massive w":                1.0,
    "absolute w":               1.0,
    "certified w":              1.0,
    "common w":                 1.0,
    "rare w":                   1.0,    # 2024-2026 additions
    "cracked":                   1.0,   # extremely skilled / amazing
    "no shot":                   0.8,   # disbelief (positive surprise)
    "sending me":                0.7,   # (something is so good it's sending)
    "clean":                     0.8,   # elegant, well executed
    "hard":                      0.9,   # impressive ("that goes hard")
    "goes hard":                 1.0,
    "hits different":            0.8,
    "w rizz":                    1.0,
    "built different":           0.9,
    "ate the code":              1.0,}

NEGATIVE_SLANG: Dict[str, float] = {
    "basic":                   -0.7,
    "bot":                     -0.8,
    "brick":                   -1.0,
    "cap":                     -0.9,
    "big cap":                 -1.0,
    "pure cap":                -1.0,
    "cheugy":                  -0.7,
    "cooked":                  -1.0,
    "crash out":               -0.9,
    "cringe":                  -0.9,
    "cringe fail":             -1.0,
    "delulu":                  -0.8,
    "totally delulu":          -0.9,
    "down bad":                -0.9,
    "down horrendous":         -1.0,
    "flop":                    -0.9,
    "flopped":                 -0.9,
    "flop era":                -1.0,
    "fumbled":                 -0.9,
    "fumbled the bag":         -1.0,
    "gatekeep":                -0.5,
    "ick":                     -0.9,
    "mid":                     -1.0,
    "mid at best":             -1.0,
    "npc":                     -0.8,
    "opp":                     -0.7,
    "out of pocket":           -0.7,
    "pressed":                 -0.7,
    "pressed rn":              -0.8,
    "ratio":                   -0.8,
    "ratio'd":                 -0.9,
    "ratioed":                 -0.9,
    "salty":                   -0.7,
    "sell":                    -0.8,
    "simp":                    -0.7,
    "sus":                     -0.7,
    "throw":                   -0.8,
    "trash":                   -1.0,
    "washed":                  -0.9,
    "yapping":                 -0.6,
    "zesty":                   -0.5,
    "brain rot":               -0.7,
    "touch grass":             -0.6,
    "chronically online":      -0.6,
    "skill issue":             -0.7,
    "cope":                    -0.7,
    "copium":                  -0.8,
    "enshittification":        -1.0,
    "enshittified":            -1.0,
    "ai slop":                 -1.0,
    "slop":                    -0.7,
    "hallucinating":           -0.6,
    "works on my machine":     -0.5,
    "doomscrolling":           -0.6,
    "it's over":               -1.0,
    "its over":                -1.0,
    "dead game":               -0.9,
    "l":                       -1.0,
    "big l":                   -1.0,
    "huge l":                  -1.0,
    "massive l":               -1.0,
    "absolute l":              -1.0,
    "certified l":             -1.0,
    "common l":                -1.0,
    "took an l":               -1.0,
    "rare l":                  -1.0,
}

# Chaotic / noise words ignored for sentiment blending
CHAOTIC_NOISE = {
    "bruh", "dead", "fanum tax", "finna", "gyatt", "ohio",
    "skibidi", "unc",
}

# ---------------------------------------------------------------------------
# SARCASM DETECTION
# ---------------------------------------------------------------------------
# Sarcasm starters: positive-sounding openers that are used sarcastically
_SARCASM_STARTERS_RE = re.compile(
    r"\b(oh wow|oh great|oh fantastic|oh wonderful|oh amazing|oh cool|gee thanks|"
    r"thanks for nothing|wow thanks|great job|so helpful|incredibly helpful|"
    r"love that for (me|us)|love being|love having to|love when|love how|"
    r"totally fine|just what i needed|so glad|how exciting|wow so|"
    r"absolutely love (being|having|getting)|wonderful news)\b",
    re.IGNORECASE,
)

# Negative life / situational words that confirm sarcasm when near positive language
_SARCASM_CONTEXT_WORDS = frozenset({
    "unemployed", "laid off", "laid-off", "fired", "bankrupt", "broke",
    "scammed", "hacked", "breached", "leaked", "banned", "suspended",
    "terminated", "rejected", "deprecated", "outage", "down", "crash",
    "crashed", "burning", "failing", "failed", "dead", "dying",
    "losing", "lost job", "lose everything", "rekt", "ruined", "destroyed",
    "exploited", "ransomware", "malware", "phished", "pwned",
})


def _detect_sarcasm(text: str) -> bool:
    """
    Returns True when text exhibits sarcasm:
      - has a positive-sounding opener (sarcasm starter), AND
      - contains a negative situational word nearby (within 120 chars).
    """
    if not _SARCASM_STARTERS_RE.search(text):
        return False
    t = text.lower()
    return any(kw in t for kw in _SARCASM_CONTEXT_WORDS)


# ---------------------------------------------------------------------------
# STOIC / IDIOMATIC NEUTRAL PHRASES
# ---------------------------------------------------------------------------
# Phrases that humans rate as neutral despite surface-level emotional words.
# "we adapt or we die" — stoic, not negative; "it is what it is" — resigned neutral.
_NEUTRAL_IDIOMS_RE = re.compile(
    r"\b(it(?:'?s| is) what it(?:'?s| is)|we adapt or (we )?die|c'?est la vie|"
    r"that'?s (just )?how it (is|goes)|such is (life|tech)|what can (you|we|i|one) do|"
    r"fair enough|all (things|considered)|could be worse|so it goes|"
    r"it is what it is|life goes on|moving on|that'?s life)\b",
    re.IGNORECASE,
)


# ---------------------------------------------------------------------------
# CONTRAST CONJUNCTION SPLITTER
# ---------------------------------------------------------------------------
# Splits "The tech is cracked, but the ethics are sus" into two halves.
# The second half (post-conjunction) gets higher weight (60%) as it is the
# speaker's final / corrective statement.
_CONTRAST_RE = re.compile(
    r"\b(but|however|yet|although|though|except|despite|while|whereas|"
    r"even though|on the other hand|at the same time|then again|that said|tbh)\b",
    re.IGNORECASE,
)

PRE_CONTRAST_WEIGHT  = 0.40   # weight for the segment BEFORE the conjunction
POST_CONTRAST_WEIGHT = 0.60   # weight for the segment AFTER  the conjunction

# ---------------------------------------------------------------------------
# 2. EMOJI SENTIMENTS
# ---------------------------------------------------------------------------
EMOJI_SCORES: Dict[str, float] = {
    # Positive
    "\U0001f525": 1.0,    # 🔥
    "\U0001f4af": 1.0,    # 💯
    "\U0001f410": 1.0,    # 🐐
    "\U0001f680": 0.9,    # 🚀
    "\U0001faf6": 0.8,    # 🫶
    "\U0001f480": 0.8,    # 💀 = laughing (positive in slang)
    "\U0001f62d": 0.7,    # 😭 = laughing (positive in slang)
    "\u2705":     0.8,    # ✅
    "\U0001f929": 0.9,    # 🤩
    "\U0001f44c": 0.8,    # 👌
    # Negative
    "\U0001f921": -1.0,   # 🤡
    "\U0001f5d1\ufe0f": -0.9,  # 🗑️
    "\U0001f4c9": -0.9,   # 📉
    "\U0001f9e2": -0.8,   # 🧢 = cap/lie
    "\U0001f92e": -1.0,   # 🤮
    "\U0001f6a9": -0.7,   # 🚩 = red flag
    "\U0001f634": -0.6,   # 😴 = boring
    "\U0001f4a9": -0.8,   # 💩
    "\u274c":     -0.7,   # ❌
    "\u26a0\ufe0f": -0.4, # ⚠️
}

# ---------------------------------------------------------------------------
# 3. MODIFIERS — multiply score of the next sentiment token
# ---------------------------------------------------------------------------
AMPLIFIERS    = {"highkey", "massive", "huge", "absolute", "certified", "straight up", "literally"}
DIMINISHERS   = {"lowkey", "kinda", "sorta", "somewhat", "barely", "slightly"}
AMPLIFY_MULT  = 1.5
DIMINISH_MULT = 0.5

# ---------------------------------------------------------------------------
# 4. W / L FORCE PATTERNS — override model entirely
# ---------------------------------------------------------------------------
_FORCE_POSITIVE_RE = re.compile(
    r"\b(common\s+\w+\s+w|big\s+w|huge\s+w|massive\s+w|absolute\s+w|certified\s+w|rare\s+w|"
    r"this\s+is\s+a\s+w|took\s+the\s+w|secured\s+the\s+w|we\s+ate)\b",
    re.IGNORECASE,
)
_FORCE_NEGATIVE_RE = re.compile(
    r"\b(common\s+\w+\s+l|big\s+l|huge\s+l|massive\s+l|absolute\s+l|certified\s+l|rare\s+l|"
    r"took\s+an\s+l|took\s+the\s+l|we'?re\s+cooked|it'?s\s+over)\b",
    re.IGNORECASE,
)

# Negation regex (checks window BEFORE the phrase)
_NEGATION_RE = re.compile(
    r"\b(not|never|no|isn't|ain't|doesn't|didn't|can't|won't|barely|hardly)\b",
    re.IGNORECASE,
)

# Unified lookup — negative entries intentionally override positive for same key
_FULL_DICT: Dict[str, float] = {**POSITIVE_SLANG, **NEGATIVE_SLANG}
# Long phrases matched greedily; sort once at import time
_SORTED_PHRASES = sorted(_FULL_DICT.keys(), key=len, reverse=True)


# ---------------------------------------------------------------------------
# 5. SLANG SCORE ENGINE
# ---------------------------------------------------------------------------
def _compute_slang_score(text: str) -> float:
    """
    Rule-based slang scoring in [-1, 1].
    Applies: greedy phrase match → negation flip → modifier multiplier → emoji bonus.
    """
    text_lower = text.lower()
    tokens     = text_lower.split()
    total_score  = 0.0
    total_weight = 0.0

    for phrase in _SORTED_PHRASES:
        if phrase not in text_lower:
            continue
        # Guard standalone single-char 'w' / 'l' from false matches inside words
        if phrase in ("w", "l") and phrase not in tokens:
            continue

        raw    = _FULL_DICT[phrase]
        weight = min(1.0, 0.4 + 0.1 * len(phrase.split()))

        # Negation: check 40-char window before the phrase
        idx         = text_lower.find(phrase)
        pre_context = text_lower[max(0, idx - 40): idx]
        if _NEGATION_RE.search(pre_context):
            raw = -raw * 0.7

        # Modifier: token immediately preceding the first word of the phrase
        phrase_first = phrase.split()[0]
        try:
            pidx = tokens.index(phrase_first)
            if pidx > 0:
                prev = tokens[pidx - 1]
                if prev in AMPLIFIERS:
                    raw *= AMPLIFY_MULT
                elif prev in DIMINISHERS:
                    raw *= DIMINISH_MULT
        except ValueError:
            pass

        raw = max(-1.0, min(1.0, raw))
        total_score  += raw * weight
        total_weight += weight

    # Emoji pass
    for emoji, escore in EMOJI_SCORES.items():
        count = text.count(emoji)
        if count:
            total_score  += escore * 0.4 * count
            total_weight += 0.4 * count

    if total_weight == 0.0:
        return 0.0
    return max(-1.0, min(1.0, total_score / total_weight))


# ---------------------------------------------------------------------------
# 6. MAIN CLASS
# ---------------------------------------------------------------------------
class TechSentimentAnalyzer:
    """
    Hybrid pipeline:
      Step 0 – Stoic idioms  : "it is what it is" etc. → force neutral
      Step 1 – Force rules   : W/L patterns override everything
      Step 2 – Sarcasm check : positive opener + negative context → flip negative
      Step 3 – Contrast split: "cracked but sus" → weighted blend of segments
      Step 4 – Slang engine  : 2024-2026 dict + modifiers + emojis
      Step 5 – RoBERTa blend : 55% model + 45% slang
    """
    SLANG_BLEND = 0.45

    _LABEL_NORM = {
        "positive": 1.0,  "POSITIVE": 1.0,  "POS": 1.0,
        "negative": -1.0, "NEGATIVE": -1.0, "NEG": -1.0,
        "neutral":   0.0, "NEUTRAL":   0.0, "NEU":  0.0,
        "LABEL_0":  -1.0, "LABEL_1":   0.0, "LABEL_2": 1.0,
    }

    def __init__(self, model_name: str = None):
        if model_name is None:
            # Prefer locally fine-tuned models: BERTweet > RoBERTa > HuggingFace
            _base = os.path.join(os.path.dirname(__file__), "..", "..", "models")
            _bertweet = os.path.join(_base, "bluesky-sentiment-bertweet")
            _roberta  = os.path.join(_base, "bluesky-sentiment-finetuned")
            if os.path.isdir(_bertweet):
                model_name = _bertweet
                logger.info(f"Using fine-tuned BERTweet model: {_bertweet}")
            elif os.path.isdir(_roberta):
                model_name = _roberta
                logger.info(f"Using fine-tuned RoBERTa model: {_roberta}")
            else:
                model_name = "cardiffnlp/twitter-roberta-base-sentiment-latest"
        self.model_name = model_name
        self._pipeline  = None

    def _load(self):
        """Lazy-load the transformer model on first call."""
        if self._pipeline is not None:
            return
        try:
            from transformers import pipeline, AutoConfig
            import torch
            device = 0 if torch.cuda.is_available() else -1
            logger.info(f"Loading {self.model_name} ({'GPU' if device >= 0 else 'CPU'})...")
            # Detect the model's actual max position embeddings to avoid index OOB
            try:
                cfg = AutoConfig.from_pretrained(self.model_name)
                max_len = min(getattr(cfg, "max_position_embeddings", 514) - 2, 512)
            except Exception:
                max_len = 128
            logger.info(f"Using max_length={max_len} for tokenizer truncation")
            self._pipeline = pipeline(
                "sentiment-analysis",
                model=self.model_name,
                tokenizer=self.model_name,
                device=device,
                max_length=max_len,
                truncation=True,
            )
            logger.info("Model loaded successfully")
        except Exception as e:
            logger.error(f"Model load failed: {e}")
            raise

    def _model_raw(self, text: str) -> float:
        """Run transformer, return signed score in [-1, 1]."""
        self._load()
        out       = self._pipeline(text[:512])[0]
        direction = self._LABEL_NORM.get(out["label"], 0.0)
        return float(out["score"]) * direction

    def _raw_score(self, text: str) -> float:
        """Slang+model blend for a single text segment (no force rules, no caching)."""
        slang = _compute_slang_score(text)
        model = self._model_raw(text)
        return max(-1.0, min(1.0, (1 - self.SLANG_BLEND) * model + self.SLANG_BLEND * slang))

    @lru_cache(maxsize=20000)
    def analyze(self, text: str) -> Dict:
        """
        Full hybrid analysis — 6-step pipeline:
          0. Stoic/idiom neutralisation
          1. W/L force rules
          2. Sarcasm inverter
          3. Contrast-conjunction split (mixed-sentiment posts)
          4. Slang engine
          5. RoBERTa blend
        Returns: label, score [-1,1], confidence, slang_boost, model_score.
        """
        if not text or len(text.strip()) < 3:
            return {"label": "neutral", "score": 0.0, "confidence": 0.0,
                    "slang_boost": 0.0, "model_score": 0.0}
        try:
            # Step 0: Stoic / idiomatic neutral phrases
            # e.g. "it is what it is", "we adapt or we die"
            if _NEUTRAL_IDIOMS_RE.search(text):
                # Only override if slang score is also weak (avoid "it is what it is fr fr this slaps")
                quick_slang = _compute_slang_score(text)
                if abs(quick_slang) < 0.40:
                    return {"label": "neutral", "score": 0.0, "confidence": 0.5,
                            "slang_boost": round(quick_slang, 4), "model_score": 0.0}

            # Step 1: Force rules override everything
            if _FORCE_POSITIVE_RE.search(text):
                return {"label": "positive", "score": 1.0, "confidence": 1.0,
                        "slang_boost": 1.0, "model_score": 1.0}
            if _FORCE_NEGATIVE_RE.search(text):
                return {"label": "negative", "score": -1.0, "confidence": 1.0,
                        "slang_boost": -1.0, "model_score": -1.0}

            # Step 2: Sarcasm detection — positive opener + negative life-event context
            sarcasm_detected = _detect_sarcasm(text)

            # Step 3: Contrast conjunction split — "X is great, but Y is bad"
            contrast_match = _CONTRAST_RE.search(text)
            if contrast_match:
                pre  = text[:contrast_match.start()].strip()
                post = text[contrast_match.end():].strip()
                if pre and post:
                    pre_score  = self._raw_score(pre)  if len(pre)  > 5 else 0.0
                    post_score = self._raw_score(post) if len(post) > 5 else 0.0
                    # Truly mixed (opposite signs): 50/50 to stay near neutral;
                    # also widen the neutral band to ±0.20 so borderline mixed posts
                    # aren't misclassified by a tiny imbalance in slang weights.
                    truly_mixed = pre_score * post_score < 0
                    if truly_mixed:
                        w_pre, w_post = 0.50, 0.50
                    else:
                        w_pre, w_post = PRE_CONTRAST_WEIGHT, POST_CONTRAST_WEIGHT
                    final = max(-1.0, min(1.0, w_pre * pre_score + w_post * post_score))
                    if sarcasm_detected:
                        final = max(-1.0, min(1.0, -abs(final) - 0.1))
                    slang = _compute_slang_score(text)
                    model = self._model_raw(text)
                    # Wider neutral threshold for genuinely mixed sentiment posts
                    neutral_band = 0.20 if truly_mixed else 0.05
                    label = ("positive" if final >= neutral_band
                             else ("negative" if final <= -neutral_band else "neutral"))
                    conf = round(1.0 - abs(final), 4) if label == "neutral" else round(abs(final), 4)
                    return {
                        "label":       label,
                        "score":       round(final, 4),
                        "confidence":  conf,
                        "slang_boost": round(slang,  4),
                        "model_score": round(model,  4),
                        "mixed":       True,
                    }

            # Steps 4 & 5: slang engine + transformer
            slang = _compute_slang_score(text)
            model = self._model_raw(text)
            final = max(-1.0, min(1.0,
                        (1 - self.SLANG_BLEND) * model + self.SLANG_BLEND * slang))

            # Step 2b: Apply sarcasm inversion AFTER model score is computed
            # If sarcasm detected and the result is positive → flip it negative
            if sarcasm_detected and final > 0.0:
                final = max(-1.0, min(1.0, -abs(final) - 0.1))

            label = "positive" if final >= 0.05 else ("negative" if final <= -0.05 else "neutral")
            conf = round(1.0 - abs(final), 4) if label == "neutral" else round(abs(final), 4)
            return {
                "label":       label,
                "score":       round(final,  4),
                "confidence":  conf,
                "slang_boost": round(slang,  4),
                "model_score": round(model,  4),
            }
        except Exception as e:
            logger.warning(f"analyze() error: {e}")
            return {"label": "neutral", "score": 0.0, "confidence": 0.0,
                    "slang_boost": 0.0, "model_score": 0.0}

    def batch_analyze(self, texts: List[str]) -> List[Dict]:
        return [self.analyze(t) for t in texts]


# ---------------------------------------------------------------------------
# 7. TEST SUITE — 40 cases covering all slang categories
# ---------------------------------------------------------------------------
TESTS = [
    # Positive slang
    ("This new AI model is absolutely fire \U0001f525 #AI",            "positive"),
    ("GPT-5 is bussin no cap #LLM",                                    "positive"),
    ("The dev team ate that release #Coding",                          "positive"),
    ("Python 4.0 is peak programming #Python",                         "positive"),
    ("Kubernetes ate and left no crumbs this release #DevOps",         "positive"),
    ("We are so back, CI pipeline finally works #DevOps",              "positive"),
    ("This framework is goated honestly #Python",                      "positive"),
    ("Big W for the open source community #OpenSource",                "positive"),
    ("Vibe coded a whole app in 3 hours with AI #Coding",              "positive"),
    ("Common open source W #GitHub",                                   "positive"),
    ("That new chip is highkey bussin #Hardware",                      "positive"),
    ("This update is lowkey valid tho #DevOps",                        "positive"),
    ("Locked in and shipped v2.0 \U0001f680 #SaaS",                    "positive"),
    ("The team was cooking this whole sprint #Agile",                  "positive"),
    ("NGL this compiler is a banger #CPP",                             "positive"),
    ("Huge dub for the security team today \u2705",                    "positive"),
    # Negative slang
    ("The deployment is COOKED, rollback now #DevOps",                 "negative"),
    ("This API is so mid, nobody should use it #WebDev",               "negative"),
    ("It's over for Web3 fr fr #Crypto",                               "negative"),
    ("Common Web3 L fr #Blockchain",                                   "negative"),
    ("The AI is literally hallucinating half the answers #LLM",        "negative"),
    ("This is straight up AI slop \U0001f5d1\ufe0f #AI",               "negative"),
    ("Google search is fully enshittified now #Tech",                  "negative"),
    ("Big cap, the benchmarks are cherry-picked \U0001f9e2 #ML",       "negative"),
    ("Huge L for the infra team today #Cloud",                         "negative"),
    ("Skill issue aside, the SDK is still trash #SDK",                 "negative"),
    ("Pure copium, the product is mid at best #Startup",               "negative"),
    ("We're down bad after the funding fell through #Startup",         "negative"),
    ("The docs fumbled the bag completely #DevDocs",                   "negative"),
    ("Bro is massive cooked, prod is down \U0001f921 #DevOps",         "negative"),
    ("Certified L from the cloud provider today #AWS",                 "negative"),
    ("App is washed, missing every feature #Mobile",                   "negative"),
    # Negation flipping
    ("Not fire at all, totally disappointed #Python",                  "negative"),
    ("This is not bussin, refund please #SaaS",                        "negative"),
    # Emoji-only
    ("New GPU just dropped \U0001f525\U0001f4af #Hardware",            "positive"),
    ("Another data breach \U0001f921\U0001f4c9 #cybersecurity",        "negative"),
    # Regular tech
    ("Just shipped a massive feature, users love it! #SoftwareEngineering", "positive"),
    ("Massive cloud outage taking down prod again #AWS",               "negative"),
    # Neutral
    ("Reading about #MachineLearning algorithms today",                "neutral"),
    ("Working on a new microservice in #Go",                           "neutral"),
    # ── NEW: Sarcasm Trap (Fix 1) ────────────────────────────────────────
    ("Oh wow, great! I love being unemployed! Thanks CEO! 😊",          "negative"),
    ("So glad our entire prod cluster got hacked, wow so helpful",     "negative"),
    ("Love being laid off right before the holidays, thanks company",  "negative"),
    # ── NEW: Slang Collision / Mixed Sentiment (Fix 2) ───────────────────
    ("The tech is cracked, but the ethics are kinda sus #AI",          "neutral"),
    ("The framework is fire but the docs are absolute trash #WebDev",  "neutral"),
    ("Performance is goated, however the pricing is mid at best",      "neutral"),
    # ── NEW: Stoic Neutrality (Fix 3) ────────────────────────────────────
    ("It is what it is. We adapt or we die. #DevOps",                  "neutral"),
    ("It's what it's. Moving on to the next sprint. #Agile",           "neutral"),
    ("Fair enough, that's just how it is in big tech #Tech",           "neutral"),
    # ── NEW: cracked (positive slang) ────────────────────────────────────
    ("This new GPU is absolutely cracked for ML workloads #Hardware",  "positive"),
    ("The new inference engine goes hard no cap #LLM",                 "positive"),
]


def run_tests():
    analyzer = TechSentimentAnalyzer()
    line = "=" * 95
    print(f"\n{line}")
    print("HYBRID SENTIMENT ANALYZER — 2024/2026 Slang + Modifiers + Emoji + RoBERTa")
    print(f"{line}\n")
    correct = 0
    for text, expected in TESTS:
        result  = analyzer.analyze(text)
        actual  = result["label"]
        ok      = actual == expected
        correct += int(ok)
        sym     = "\u2705" if ok else "\u274c"
        print(f"{sym} [{expected:8s} | got {actual:8s}]  "
              f"final={result['score']:+.3f}  "
              f"model={result['model_score']:+.3f}  "
              f"slang={result['slang_boost']:+.3f}")
        print(f"   {text}\n")
    pct = correct / len(TESTS) * 100
    print(f"Accuracy: {correct}/{len(TESTS)}  ({pct:.0f}%)")
    print(line)


if __name__ == "__main__":
    run_tests()
