"""Text helpers over Vision OCR boxes [text, conf, x, y, w, h] (normalized, top-left origin)."""
import re

TIME_RE = re.compile(r"(?<![\d/])([01]?\d)\s?[:\.\-;]\s?([0-5]\d)\s?[:\.\-;]\s?([0-5]\d)(?![\d.])")
PX_RE = re.compile(r"^\$?\d{1,4}\.\d{1,6}$")
# Vision sometimes reads Latin capitals in tickers and headers as Cyrillic look-alikes
CYR = str.maketrans("АВСЕНКМОРТХУаеорсху", "ABCEHKMOPTXYaeopcxy")


def tod(h, m, s):
    return int(h) * 3600 + int(m) * 60 + int(s)


def fmt(sec):
    sec = int(round(sec))
    return f"{sec // 3600:02d}:{sec % 3600 // 60:02d}:{sec % 60:02d}"


def times_in(text):
    """Every HH:MM:SS (4:00 to 16:59, or 1-4 pm) in text, as seconds after midnight."""
    t = text.replace("O", "0").replace("o", "0")
    out = []
    for m in TIME_RE.finditer(t):
        h, mi, s = m.groups()
        h = int(h)
        if 4 <= h <= 16:
            out.append(tod(h, mi, s))
        elif 1 <= h <= 4 and re.search(r"pm|PM", text):
            out.append(tod(h + 12, mi, s))
    return out


def clock_candidates(r):
    """[(sec, kind, height, x, y)] for every time printed on screen: a big standalone clock, a chart clock, or other."""
    out = []
    for t in r:
        text, conf, x, y, w, h = t
        for sec in times_in(text):
            just_time = bool(re.fullmatch(r"\s*[0-9Oo]{1,2}\s?[:\.\-;]\s?[0-9Oo]{2}\s?[:\.\-;]\s?[0-9Oo]{2}\s*", text))
            if just_time and h >= 0.025:
                kind = "big"
            elif "UTC" in text or "(UT" in text or "ITC" in text:
                kind = "chart"
            else:
                kind = "other"
            out.append((sec, kind, h, x, y))
    return out


def rows(r, gap=0.06):
    """Group boxes into text rows (same line, horizontally contiguous)."""
    boxes = sorted(r, key=lambda t: t[3] + t[5] / 2)
    lines = []
    for b in boxes:
        cy = b[3] + b[5] / 2
        for ln in lines:
            if abs(ln["cy"] - cy) <= max(0.004, 0.45 * min(ln["h"], b[5])):
                ln["b"].append(b)
                break
        else:
            lines.append({"cy": cy, "h": b[5], "b": [b]})
    out = []
    for ln in lines:
        bs = sorted(ln["b"], key=lambda t: t[2])
        seg = [bs[0]]
        for b in bs[1:]:
            if b[2] - (seg[-1][2] + seg[-1][4]) > gap:
                out.append(seg)
                seg = [b]
            else:
                seg.append(b)
        out.append(seg)
    return out


def tokens(seg):
    out = []
    for b in seg:
        for tok in b[0].translate(CYR).replace("|", " ").split():
            out.append((tok, b))
    return out


def to_int(tok):
    t = tok.strip("()+").replace(",", "")
    if not t.isdigit():
        return None
    return int(t)


def to_px(tok):
    t = tok.lstrip("$").rstrip(",")
    if PX_RE.match(t) or PX_RE.match("$" + t):
        try:
            return float(t)
        except ValueError:
            return None
    return None
