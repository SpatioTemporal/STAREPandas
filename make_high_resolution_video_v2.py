"""Record version 2 of the high-resolution demo video, inside JupyterLab.

Differs from make_high_resolution_video.py (version 1, kept) as follows:

* the notebook is shown in JupyterLab (tab, toolbar, borders), as in the first
  video, and a few code cells are visible;
* frames are rendered one by one against the voice track instead of being filmed
  in real time, so there is no calibration flash and no drift;
* the voice is pluggable: a folder of recorded clips (--clips), a local neural
  voice (--engine kokoro, the default) or macOS (--engine say).

    PATH=/opt/miniconda3/envs/starepandas_3.12_v3/bin:$PATH python make_high_resolution_video_v2.py --check
    ... make_high_resolution_video_v2.py                    # all scenes
    ... make_high_resolution_video_v2.py --scenes 2         # one scene, no chapters
    ... make_high_resolution_video_v2.py --clips DIR        # s1_0.wav, s1_1.mp3, ... instead of the stand-in voice
    ... make_high_resolution_video_v2.py --export-script F  # the clip list, one entry per file name

The notebook is copied and trusted in the work folder; nothing is executed.
"""
from __future__ import annotations

import argparse
import glob
import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import time
import wave

import imageio_ffmpeg
import numpy as np
from PIL import Image
from playwright.sync_api import sync_playwright

REPO = os.path.dirname(os.path.abspath(__file__))
NB = os.path.join(REPO, "starepandas", "stare_pods_high_resolution.ipynb")
FFMPEG = imageio_ffmpeg.get_ffmpeg_exe()
TTS = os.path.expanduser("~/.cache/kokoro-tts")
CSS_W, CSS_H, SCALE = 1200, 675, 1.6            # = 1920x1080, text as large as in the first video
FPS, SR = 25, 44100
LEAD, HOLD, FADE = 0.8, 2.0, 1.0
PORT = 8931
SHOWN_CODE = (3, 9, 11)                         # notebook cells whose code stays visible (Parts 1, 4 and 5)

SPEAK = [
    (r"\bQ-L-(\w+)\b", r"Q L \1"), (r"\bSTARE-PODS\b", "STARE pods"), (r"\bAMSR2\b", "A M S R two"),
    (r"\bATMS\b", "A T M S"), (r"\bGMI\b", "G M I"), (r"\bSSMIS\b", "S S M I S"), (r"\bS3\b", "S three"),
    (r"\b2025\b", "twenty twenty-five"), (r"\bWashington, D\.C\. (is|covers)\b", r"Washington D C \1"),
    (r"\bWashington, D\.C\.,", "Washington D C,"), (r"\bD\.C\.", "D C."), (r"\s*[—…]\s*", ", "),
]

HL1 = "12,451,867 chunks of 16 scan groups"
T1 = "Storage Level and Index Level, by Instrument"
HL2 = "Catalog-first discovery at QL4"
CC = "Conjunction Candidates in Virginia's QL4 Pods, 2025Q1"
HL3 = "383 pod-level candidates"
OC = "8 of the 30 Candidate Occasions, Checked at QL8"
QQ = "The QL4 Query and What It Returned"
ZL = "The Zoom Ladder — One Occasion, QL4 to QL11"
MT = "AMSR2 and GMI at 89 GHz, Matched by Trixel"
PR = "Each Pair at the Finest Level Both Instruments Fill"
DC = "What Each Instrument Saw over Washington D.C."
EE = "One Occasion, End to End"
WY = "Why the Store Stays at QL4"
RECAP = "Three messages to take away"

TITLES = ["The question, and the plan", "What each data element carries", "Catalog first, at QL4",
          "From candidates to checked overlaps", "The zoom ladder", "Statistics at QL10",
          "Down to Washington D.C.", "What the zoom costs", "Three takeaways"]


def timing(step):
    """Seconds shown for a step in the notebook's "One Occasion, End to End" table, as printed."""
    import html
    for c in json.load(open(NB))["cells"]:
        for o in c.get("outputs", []):
            x = "".join(o.get("data", {}).get("text/html", []))
            if EE in x:
                x = html.unescape(re.sub(r"<[^>]+>", "|", re.sub(r"<style.*?</style>", "", x, flags=re.S)))
                return re.search(re.escape(step) + r".*?\|(\d+\.\d\d)\|", x, flags=re.S).group(1)
    raise SystemExit("timing table not found")


# Targets: ("top",) · ("text", t[, nth]) · ("title", t) · ("cell", table, value[, nth]) · ("row", table, value[, nth])
#          ("rows", table, value, n): n rows from the one holding value
#          ("img", k) · ("imgpt", k, fx, fy) · ("code", cell, line text)
# A scroll target may be wrapped as (target, margin): CSS pixels left above it.
def scenes(P):
    q, d, g, s = (timing(x) for x in ("Catalog query at QL4", "Download", "Region test", "Trixel statistics"))
    assert 2.5 <= float(q) < 3.5 and 2.5 <= float(d) < 3.5 and float(g) < 0.3 and float(s) < 0.3
    hold = dict(pause=P)
    return [
        [   # 1
            dict(say="In the first video, STARE-PODS found conjunctions — instruments observing the same place within minutes of each other — from catalog records alone. It did that per pod, and a pod is a Q-L-four triangle roughly seven hundred kilometers on a side."),
            dict(scroll=("text", "A pod is coarse on purpose"), say="That raises a fair question. If the data are stored at seven hundred kilometers, can they only be analyzed at seven hundred kilometers?",
                 cues=[("can they only", ("text", "coarse storage does not mean coarse analysis"))]),
            dict(say="The answer is no, and this video shows why. The store and its catalog stay at Q-L-four. But every data element inside a chunk carries its own STARE index, with its location at full precision. So after download we can work at Q-L-ten — about ten kilometers — with no finer chunks, no second index, and no regridded copy of the data.",
                 cues=[("The store and", ("text", "In the catalog and on S3, everything stays at QL4")),
                       ("So after download", ("text", "After download, the analysis level is a free choice"))]),
            dict(scroll=(("text", "The region is"), 40), say="Here is the plan. We start with what is stored, and what each data element carries. We find candidates over Virginia in the catalog, at Q-L-four, and check them on the data. Then we follow one occasion down to Q-L-ten, compare two instruments there, close in on Washington, D.C., and finish with what it all costs.",
                 cues=[("what is stored", ("li", "What is stored")), ("We find candidates", ("li", "Catalog first, at QL4")),
                       ("check them", ("li", "From candidates to checked")), ("follow one", ("li", "The zoom ladder")),
                       ("compare two", ("li", "Statistics at QL10")), ("close in", ("li", "Down to Washington D.C.")),
                       ("what it all", ("li", "What the zoom costs"))]),
            dict(bridge=(("text", HL1), 250), say="First, what a chunk actually holds."),
        ],
        [   # 2
            dict(say="The store is the same as before: the first quarter of 2025, four microwave radiometers, twelve and a half million chunks in two thousand forty-eight pods. That is the only partitioning there is.",
                 cues=[("twelve and a half", ("text", HL1))]),
            dict(scroll=(("title", T1), 60), say="This table reads the index back from one day of chunks in the pod over Washington. Storage is Q-L-four for everything. The index level is each instrument's own, and it is approximate: a whole number whose scale comes near the spacing of that instrument's samples along the scan. GMI, and AMSR2's eighty-nine gigahertz channels, sample every four and a half to six kilometers — close to Q-L-eleven. ATMS scans across its track, so its spacing runs from about sixteen kilometers to more than sixty.",
                 cues=[("Storage is", ("cell", T1, "Stored")), ("The index level", ("cell", T1, "Approximate index level")),
                       ("the spacing of", ("cell", T1, "Measured spacing")),
                       ("GMI, and", ("row", T1, "5.5–6.3")), ("eighty-nine gigahertz", ("row", T1, "S5–S6")),
                       ("ATMS scans", ("row", T1, "16–66"))]),
            hold,
            dict(say="Those levels bound how far each instrument can be zoomed."),
            dict(bridge=(("text", HL2), 30), say="Finding the data still happens at Q-L-four."),
        ],
        [   # 3
            dict(say="Virginia's cover at Q-L-four is four pods. The catalog returns the records of those four pods: about twenty thousand out of twelve and a half million — a six-hundred-fold reduction, with no science data opened.",
                 cues=[("about twenty thousand", ("text", HL2))]),
            dict(scroll=("img", 0), say="The figure shows why Q-L-four is a storage level and not an analysis level. On the left, four pods run far past the state. Allowed down to Q-L-seven, the cover follows the outline loosely. At Q-L-ten, eight hundred trixels hug the border.",
                 cues=[("On the left", ("imgpt", 0, 0.17, 0.55)), ("Allowed down", ("imgpt", 0, 0.50, 0.55)), ("At Q-L-ten", ("imgpt", 0, 0.83, 0.55))]),
            hold,
            dict(say="We use that fine cover later, on the laptop — never in the catalog."),
            dict(scroll=(("title", CC), 60), say="The catalog also gives us conjunction candidates in those pods. At thirty minutes, there are three hundred eighty-three events where three instruments shared a pod.",
                 cues=[("At thirty minutes", ("row", CC, "Δt = 30 min")), ("three hundred eighty-three", ("cell", CC, "383"))]),
            dict(bridge=(("text", HL3), 30), say="But sharing a pod is not the same as sharing the ground."),
        ],
        [   # 4
            dict(say="A swath can cross a pod through one corner. So three instruments can pass over the same Q-L-four triangle and have very little of Virginia in common. The catalog cannot tell. The data elements can."),
            dict(say="So we check every candidate. The three hundred eighty-three pod-level events come down to thirty separate occasions. For each one we download about a dozen chunks and run the same conjunction search again — this time per Q-L-eight trixel, about forty kilometers, instead of per pod. Of the thirty occasions, sixteen have trixels that all three instruments observed, and in seven of those all three also observed Washington.",
                 cues=[("The three hundred", ("text", HL3))]),
            dict(scroll=(("title", OC), 20), say="The table lists eight of them, pass by pass: the seven over Washington, and the example from the first video. The best occasion covers every one of Virginia's trixels.",
                 cues=[("pass by pass", ("cell", OC, "Passes over Virginia")), ("the seven", ("cell", OC, "over D.C.")), ("The best", ("rows", OC, "100%", 4))]),
            dict(say="The first video's example, February eighth, covers seven percent.",
                 cues=[("February eighth", ("rows", OC, "7%", 4))]),
            hold,
            dict(scroll=("img", 1), say="Here are two of them side by side. Dark blue is where all three instruments observed the same trixel. On the left, February eighth: a corner by the coast. On the right, January sixth: most of the state, and Washington with it.",
                 cues=[("On the left", ("imgpt", 1, 0.27, 0.55)), ("On the right", ("imgpt", 1, 0.73, 0.55))]),
            hold,
            dict(bridge=(("code", 9, "in_occasion = s1"), 60), say="We follow January sixth, with all of its data."),
        ],
        [   # 5
            dict(say="On January sixth, AMSR2 and GMI crossed Virginia four minutes apart, with ATMS before and after. The query is the usual one: four pod codes and a time period. One line asks the catalog, one reads the chunks from S3, and one keeps what lies inside Virginia.",
                 cues=[("One line asks", ("code", 9, "event_rows = chunk_records")), ("one reads", ("code", 9, "px = demo.read_chunks(event_rows)")),
                       ("one keeps", ("code", 9, "px['in_virginia'] ="))]),
            dict(scroll=(("title", QQ), 60), say="It returns sixty-four chunks — three point six megabytes, a hundred fifteen thousand data elements. About one in six lies inside Virginia.",
                 cues=[("sixty-four chunks", ("row", QQ, "Chunks matched")), ("three point six", ("row", QQ, "3.6 MB")),
                       ("a hundred fifteen", ("row", QQ, "115,199")), ("About one in six", ("row", QQ, "18,656 (16%)"))]),
            dict(scroll=("img", 2), say="Now the zoom. This is one download, drawn at four levels: AMSR2 on top, GMI below, both at eighty-nine gigahertz. At Q-L-four there are four values and nothing to see. At Q-L-eight a pattern appears. At Q-L-ten both instruments show the same cold area over northern Virginia, four minutes apart, independently.",
                 cues=[("AMSR2 on top", ("imgpt", 2, 0.46, 0.30)), ("GMI below", ("imgpt", 2, 0.46, 0.73)), ("At Q-L-four", ("imgpt", 2, 0.12, 0.50)),
                       ("At Q-L-eight", ("imgpt", 2, 0.58, 0.50)), ("At Q-L-ten", ("imgpt", 2, 0.84, 0.36)), ("four minutes apart", ("imgpt", 2, 0.84, 0.70))]),
            hold,
            dict(say="January sixth was the day of a snowstorm that left six to ten inches across northern Virginia and Washington, and that cold area is consistent with it."),
            dict(scroll=(("title", ZL), 40), say="The table is the same ladder in numbers. AMSR2 goes from four trixels to seventeen hundred at Q-L-ten. ATMS gains almost nothing past Q-L-nine. And the share of trixels that all three observed drops from seventy-two percent at Q-L-eight to twenty-eight at Q-L-nine. You can zoom as far as the coarsest instrument still fills the trixels.",
                 cues=[("four trixels", ("cell", ZL, "4", 0)), ("seventeen hundred", ("cell", ZL, "1,700")), ("ATMS gains", ("cell", ZL, "228")),
                       ("seventy-two percent", ("cell", ZL, "72%")), ("twenty-eight", ("cell", ZL, "28%"))]),
            hold,
            dict(bridge=(("code", 11, "with T4.step('statistics')"), 60), say="With two instruments on the same trixels, comparing them is simple."),
        ],
        [   # 6
            dict(say="For every trixel that both AMSR2 and GMI observed, we take each one's mean brightness temperature and compare them. This line does it, at every level. The data elements are grouped by trixel on the fly. Nothing is interpolated.",
                 cues=[("This line", ("code", 11, "matched = {level: zoom.matchup"))]),
            dict(scroll=(("title", MT), 60), say="At Q-L-four that comparison has four points. At Q-L-ten it has more than twelve hundred. The correlation is zero point eight seven, and the mean difference is three tenths of a kelvin.",
                 cues=[("four points", ("cell", MT, "4", 0)), ("more than twelve", ("cell", MT, "1,214", 0)), ("zero point", ("cell", MT, "0.87")), ("three tenths", ("cell", MT, "−0.3", 2))]),
            hold,
            dict(scroll=("img", 3), say="The scatter plots show it level by level: more points, more spread, the same line. The map on the right shows where the two differ at Q-L-ten — mostly along the coast, where the two footprints mix land and water differently.",
                 cues=[("The scatter plots", ("imgpt", 3, 0.14, 0.50)), ("more points", ("imgpt", 3, 0.37, 0.50)), ("the same line", ("imgpt", 3, 0.60, 0.50)), ("The map on", ("imgpt", 3, 0.84, 0.55))]),
            hold,
            dict(scroll=(("title", PR), 60), say="Each pair belongs at the finest level both instruments still fill: Q-L-ten for AMSR2 with GMI, Q-L-eight for anything with ATMS. This illustrates the method. It is not a calibration.",
                 cues=[("Q-L-ten for", ("cell", PR, "QL10 (≈ 10 km)")), ("Q-L-eight for", ("cell", PR, "QL8 (≈ 40 km)", 0))]),
            dict(bridge=(("title", DC), 60), say="The same chunks go one step further."),
        ],
        [   # 7
            dict(say="Washington, D.C. covers about a hundred seventy-seven square kilometers — three Q-L-ten trixels' worth. It lies in one of the four pods we already have, so nothing more is downloaded."),
            dict(say="One pass puts about ten AMSR2 or GMI data elements over the city, and two or three from ATMS. They agree to within about five kelvin. That is a look, not a statistic. A statistic needs many passes, and the store holds the whole quarter.",
                 cues=[("about ten", ("cell", DC, "12")), ("or GMI", ("cell", DC, "8")), ("two or three", ("cell", DC, "2", 0)), ("They agree", ("cell", DC, "Mean brightness"))]),
            hold,
            dict(scroll=("img", 4), say="In the close-up, every data element is drawn at its own index level. AMSR2 and GMI are the small triangles. ATMS is the large ones. Each instrument's sampling is right there on the map.",
                 cues=[("AMSR2 and GMI", ("imgpt", 4, 0.17, 0.55)), ("small triangles", ("imgpt", 4, 0.47, 0.55)), ("ATMS is", ("imgpt", 4, 0.78, 0.55))]),
            hold,
            dict(bridge=(("title", EE), 60), say="So what did all of this cost?"),
        ],
        [   # 8
            dict(say="For January sixth: about three seconds for the catalog query, about three for the download, and a small fraction of a second for everything else — the region test and all of the statistics. The zoom is nearly free, because it is arithmetic on an index the data already carry.",
                 cues=[("about three seconds", ("cell", EE, q)), ("about three for", ("cell", EE, d)), ("a small fraction", ("cell", EE, g)), ("all of the", ("cell", EE, s))]),
            hold,
            dict(scroll=(("title", WY, 1), 60), say="And this is why the store stays at Q-L-four. We downloaded about six data elements for every one we used, and it cost a few megabytes. Partitioned at Q-L-six, we would download less than half as much — with fourteen times as many objects and catalog records. At Q-L-ten, almost every object would hold a single data element.",
                 cues=[("about six", ("cell", WY, "6.2")), ("less than half", ("cell", WY, "2.3")), ("fourteen times", ("cell", WY, "14×")), ("At Q-L-ten", ("row", WY, "88,927"))]),
            hold,
            dict(bridge=(("text", RECAP), 130), say="Three things to take away."),
        ],
        [   # 9
            dict(say="One. Storage level and analysis level are separate choices. The store stays at Q-L-four; the index inside the data takes you finer.",
                 cues=[("One", ("li", "Storage level and analysis level are separate choices"))]),
            dict(say="Two. A pod-level conjunction is a candidate. The fine level checks it — and sometimes it does not hold up.",
                 cues=[("Two", ("li", "A pod-level conjunction is a candidate; the fine level checks it"))]),
            dict(say="Three. Each instrument sets its own limit, and a comparison belongs at the finest level both instruments still fill.",
                 cues=[("Three", ("li", "Each instrument sets its own limit"))]),
            dict(say="One caution. Zooming in does not create resolution. A ten-kilometer trixel does not sharpen a thirty-kilometer footprint.",
                 cues=[("One caution", ("text", "Zooming in does not create resolution"))]),
            dict(park=True, say="Thank you."),
        ],
    ]


# ─────────────────────────────── voice ───────────────────────────────
def speakable(text):
    for pat, rep in SPEAK:
        text = re.sub(pat, rep, text)
    return text


KOKORO = """
import json, sys, soundfile as sf
from kokoro_onnx import Kokoro
k = Kokoro('kokoro-v1.0.onnx', 'voices-v1.0.bin')
for text, path, voice, speed in json.load(sys.stdin):
    a, r = k.create(text, voice=voice, speed=speed, lang='en-us'); sf.write(path, a, r)
"""


def load_audio(path):
    raw = subprocess.run([FFMPEG, "-loglevel", "error", "-i", path, "-f", "f32le", "-ac", "1", "-ar", str(SR), "-"],
                         capture_output=True, check=True).stdout
    return np.frombuffer(raw, dtype="<f4")


def voice(segments, a, work):
    """{(scene, step): samples}; segments = [(scene, step, text)]."""
    out, todo, paths = {}, [], {}
    for si, k, text in segments:
        if a.clips:
            found = [p for p in glob.glob(os.path.join(a.clips, f"s{si}_{k}.*"))]
            if len(found) != 1:
                raise SystemExit(f"clip s{si}_{k}: expected one file, found {found}")
            paths[si, k] = found[0]
            continue
        spoken = speakable(text)
        if a.engine == "kokoro":                        # this voice reads a lone "A" as the article
            spoken = re.sub(r"\bA (?=M S R|T M S)", "Eigh ", spoken).replace("regridded", "re-gridded")
        key = hashlib.sha1(f"{a.engine}|{a.voice}|{a.speed}|{spoken}".encode()).hexdigest()[:10]
        p = os.path.join(work, "voice", f"s{si}_{k}_{key}." + ("wav" if a.engine == "kokoro" else "aiff"))
        paths[si, k] = p
        if not os.path.exists(p):
            todo.append([spoken, p, a.voice, a.speed])
    os.makedirs(os.path.join(work, "voice"), exist_ok=True)
    if todo and a.engine == "kokoro":
        subprocess.run([os.path.join(TTS, "venv", "bin", "python"), "-c", KOKORO], input=json.dumps(todo),
                       text=True, cwd=TTS, check=True)
    elif todo:
        for text, p, v, speed in todo:
            subprocess.run(["say", "-v", v, "-r", str(int(150 * speed)), "-o", p, text], check=True)
    for key, p in paths.items():
        out[key] = load_audio(p)
    return out


def cue_fraction(text, phrase):
    """Where in the clip a phrase starts, 0–1: spoken characters, plus weight for the pauses at punctuation."""
    clean = lambda w: re.sub(r"[^\w'-]", "", w).lower()
    words, want = text.split(), [clean(w) for w in phrase.split()]
    cost = []
    for w in words:
        c = len(speakable(w)) + 1
        c += 6 if w[-1] in ".?!:" else 3 if w[-1] in ",;—" else 0
        cost.append(c)
    low = [clean(w) for w in words]
    for i in range(len(low)):
        if low[i:i + len(want)] == want:
            return sum(cost[:i]) / sum(cost)
    raise ValueError(f"cue {phrase!r} not in {text[:60]!r}")


# ────────────────────────────── JupyterLab ───────────────────────────
class Lab:
    """A private JupyterLab server on a trusted copy of the notebook."""

    def __init__(self, work):
        root = os.path.join(work, "lab")
        shutil.rmtree(root, ignore_errors=True)
        for d in ("root", "data", "ws", "user/@jupyterlab/notebook-extension", "user/@jupyterlab/apputils-extension"):
            os.makedirs(os.path.join(root, d))
        shutil.copy(NB, os.path.join(root, "root"))
        json.dump({"windowingMode": "none"}, open(os.path.join(root, "user/@jupyterlab/notebook-extension/tracker.jupyterlab-settings"), "w"))
        json.dump({"fetchNews": "false", "checkForUpdates": False},
                  open(os.path.join(root, "user/@jupyterlab/apputils-extension/notification.jupyterlab-settings"), "w"))
        env = {**os.environ, "JUPYTER_DATA_DIR": os.path.join(root, "data"),
               "JUPYTERLAB_SETTINGS_DIR": os.path.join(root, "user"), "JUPYTERLAB_WORKSPACES_DIR": os.path.join(root, "ws")}
        subprocess.run(["jupyter", "trust", os.path.join(root, "root", os.path.basename(NB))], env=env, check=True)
        self.proc = subprocess.Popen(
            ["jupyter", "lab", "--no-browser", "--ip=127.0.0.1", f"--port={PORT}", "--ServerApp.port_retries=0",
             f"--ServerApp.root_dir={root}/root", "--IdentityProvider.token=localtest"],
            env=env, stdout=open(os.path.join(root, "log"), "w"), stderr=subprocess.STDOUT)

    def close(self):
        self.proc.terminate()
        self.proc.wait(20)


CSS = """
.jp-Toolbar.jp-cell-toolbar, .jp-cell-toolbar, .jp-Notebook-footer, #jp-toast-container, .Toastify { display: none !important; }
:root { --jp-private-horizontal-tab-width: 300px !important; }
.hide-code > .jp-Cell-inputWrapper { display: none !important; }
.jp-Notebook .jp-OutputArea-output img { max-height: 540px !important; max-width: 100% !important; width: auto !important;
   display: block; margin: 0 auto; }
#cur { position: fixed; left: 0; top: 0; width: 23px; height: 31px; z-index: 99999; pointer-events: none;
   transform: translate(-200px,-200px); filter: drop-shadow(1px 2px 2px rgba(0,0,0,.45)); }
#box { position: fixed; z-index: 99998; pointer-events: none; box-sizing: border-box; border: 2.5px solid #d7263d; border-radius: 3px; display: none; }
"""

JS = """
(shown) => {
  const outer = document.querySelector('.jp-NotebookPanel .jp-WindowedPanel-outer') || document.querySelector('.jp-Notebook');
  window.__outer = outer;
  document.querySelectorAll('.jp-Notebook .jp-Cell').forEach((c, i) => {
    if (c.classList.contains('jp-CodeCell') && !shown.includes(i)) c.classList.add('hide-code'); });
  document.querySelectorAll('.jp-Notebook table').forEach(t => { if (/The Passes over Virginia in the Period/.test(t.textContent))
    t.closest('.jp-OutputArea-child').style.display = 'none'; });
  const c = document.createElement('div'); c.id = 'cur';
  c.innerHTML = `<svg viewBox="0 0 34 46" width="23" height="31"><path d="M2 2 L2 36 L11 27 L17 42 L23 39 L17 25 L30 25 Z"
     fill="#111" stroke="#fff" stroke-width="2.5" stroke-linejoin="round"/></svg>`;
  document.body.appendChild(c);
  const b = document.createElement('div'); b.id = 'box'; document.body.appendChild(b);
  window.__cursor = (x, y) => { c.style.transform = `translate(${x}px,${y}px)`; };
  window.__box = r => { if (!r) { b.style.display = 'none'; return; }
    const o = outer.getBoundingClientRect(), x0 = Math.max(r.x - r.side, o.left + 2), y0 = Math.max(r.y - r.pad, o.top + 2),
          x1 = Math.min(r.x + r.width + r.side, o.right - 16), y1 = Math.min(r.y + r.height + r.pad, o.bottom - 2);
    b.style.display = 'block'; b.style.left = x0 + 'px'; b.style.top = y0 + 'px';
    b.style.width = (x1 - x0) + 'px'; b.style.height = (y1 - y0) + 'px'; };
  const o = outer.getBoundingClientRect();
  return {top: o.top, bottom: o.bottom, left: o.left, right: o.right};
}
"""


def open_lab(p):
    browser = p.chromium.launch()
    page = browser.new_page(viewport={"width": CSS_W, "height": CSS_H}, device_scale_factor=SCALE)
    for _ in range(60):
        try:
            page.goto(f"http://127.0.0.1:{PORT}/lab/tree/{os.path.basename(NB)}?token=localtest")
            break
        except Exception:
            time.sleep(1)
    page.wait_for_selector(".jp-Notebook .jp-Cell", timeout=90000)
    page.wait_for_timeout(8000)
    if page.locator(".jp-SideBar.jp-mod-left .lm-mod-current").count():
        page.keyboard.press("Meta+b")
    page.add_style_tag(content=CSS)
    page.wait_for_timeout(1500)
    view = page.evaluate(JS, list(SHOWN_CODE))
    page.wait_for_timeout(1500)
    return browser, page, view


class Stage:
    def __init__(self, page, view):
        self.page, self.view = page, view
        self.out = page.locator(".jp-Notebook .jp-OutputArea-output, .jp-Notebook .jp-MarkdownOutput")

    def locate(self, t):
        kind = t[0]
        if kind in ("img", "imgpt"):
            return self.page.locator(".jp-Notebook .jp-OutputArea-output img").nth(t[1])
        if kind in ("title", "text"):
            return self.out.get_by_text(t[1], exact=False).nth(t[2] if len(t) > 2 else 0)
        if kind == "li":
            return self.out.locator("li", has_text=t[1]).first
        if kind == "code":
            cell = self.page.locator(".jp-Notebook .jp-Cell").nth(t[1])
            line = cell.locator(".cm-line", has_text=t[2])
            if line.count() == 0:                       # the editor only draws lines near the viewport
                cell.evaluate("e => { window.__keep = __outer.scrollTop; e.scrollIntoView({block: 'start'}); }")
                self.page.wait_for_timeout(500)
            return line.first
        table = self.out.locator("table", has_text=t[1]).first
        cells = table.get_by_text(t[2], exact=True)
        if cells.count() == 0:
            cells = table.get_by_text(t[2], exact=False)
        cell = cells.nth(t[3] if len(t) > 3 and kind != "rows" else 0)
        return cell.locator("xpath=ancestor-or-self::tr[1]") if kind in ("row", "rows") else cell.locator("xpath=ancestor-or-self::*[self::td or self::th][1]")

    def box(self, t):
        loc = self.locate(t)
        loc.wait_for(state="attached", timeout=5000)
        if t[0] == "code":                              # the text, not the full-width line
            return loc.evaluate("e => { const r = document.createRange(); r.selectNodeContents(e); const b = r.getBoundingClientRect(); return {x: b.x, y: b.y, width: b.width, height: b.height}; }")
        b = loc.bounding_box()
        if t[0] == "rows":
            b["height"] = loc.evaluate("(e, n) => { const r = e.parentElement.rows, i = [...r].indexOf(e); return r[i + n - 1].getBoundingClientRect().bottom - e.getBoundingClientRect().top; }", t[3])
        return b

    def scroll_top(self):
        return self.page.evaluate("__outer.scrollTop")

    def goal(self, target):
        """scrollTop that brings a target to its margin."""
        if target[0] == "top":
            return 0
        t, margin = target if isinstance(target[0], tuple) else (target, 24)
        before = self.scroll_top()
        b = self.box(t)
        y = self.scroll_top() + b["y"] - self.view["top"] - margin
        self.page.evaluate("y => { __outer.scrollTop = y; }", before)
        limit = self.page.evaluate("__outer.scrollHeight - __outer.clientHeight")
        return min(max(0, y), limit)


# ─────────────────────────────── film ────────────────────────────────
ease = lambda u: 4 * u ** 3 if u < .5 else 1 - (-2 * u + 2) ** 3 / 2


class Film:
    """Frames go to ffmpeg as they are rendered; a still is rendered once and repeated."""

    def __init__(self, stage, path):
        self.st, self.n, self.last, self.cur, self.lit = stage, 0, None, None, None
        self.enc = subprocess.Popen(
            [FFMPEG, "-loglevel", "error", "-y", "-f", "rawvideo", "-pix_fmt", "rgb24", "-s", "1920x1080", "-r", str(FPS),
             "-i", "-", "-c:v", "libx264", "-preset", "medium", "-crf", "17", "-pix_fmt", "yuv420p", path], stdin=subprocess.PIPE)

    @property
    def t(self):
        return self.n / FPS

    def shot(self):
        im = Image.open(io.BytesIO(self.st.page.screenshot(type="png"))).convert("RGB")
        assert im.size == (1920, 1080), im.size
        self.last = im.tobytes()

    def put(self, data=None):
        self.enc.stdin.write(data or self.last)
        self.n += 1

    def until(self, t):
        if self.last is None:
            self.shot()
        while self.t < t - 1e-6:
            self.put()

    def animate(self, seconds, setter):
        k = max(1, round(seconds * FPS))
        for i in range(1, k + 1):
            setter(ease(i / k))
            self.shot()
            self.put()

    def park(self):
        self.st.page.evaluate("() => { __cursor(-200, -200); __box(null); }")
        self.cur = self.lit = None
        self.shot()

    def scroll(self, target, seconds=None):
        self.park()
        y0, y1 = self.st.scroll_top(), self.st.goal(target)
        if seconds is None:
            seconds = min(1.6, max(0.8, abs(y1 - y0) / 1500))
        self.animate(seconds, lambda u: self.st.page.evaluate("y => { __outer.scrollTop = y; }", y0 + (y1 - y0) * u))
        self.st.page.wait_for_timeout(250)              # let the code editor finish drawing
        self.shot()

    def point(self, t):
        pg, v = self.st.page, self.st.view
        b = self.st.box(t)
        fx, fy = (t[2], t[3]) if t[0] == "imgpt" else (0.5, 0.5)
        x, y = b["x"] + b["width"] * fx, b["y"] + b["height"] * fy
        pg.evaluate("__box(null)")
        low, high = (v["bottom"] - 12, v["top"] + 6)
        if t[0] != "imgpt" and (b["y"] + b["height"] > low or b["y"] < high):      # off screen: bring it in
            y0 = self.st.scroll_top()
            y1 = y0 + b["y"] + b["height"] - (low - 60) if b["y"] + b["height"] > low else y0 + b["y"] - high - 60
            self.animate(0.6, lambda u: pg.evaluate("y => { __outer.scrollTop = y; }", y0 + (y1 - y0) * u))
            b = self.st.box(t)
            y = b["y"] + b["height"] * fy
        if t[0] in ("text", "li", "code", "row", "rows"):       # boxed as a whole: keep the pointer off the words
            x, y = min(b["x"] + b["width"] + 14, v["right"] - 60), b["y"] + b["height"] - 4
        elif t[0] == "cell":
            x, y = b["x"] + b["width"] - 4, b["y"] + b["height"] - 2
        sx, sy = self.cur or (x + 160, y + 120)
        self.animate(0.48, lambda u: pg.evaluate("([x, y]) => __cursor(x, y)", [sx + (x - sx) * u, sy + (y - sy) * u]))
        self.cur = (x, y)
        if t[0] != "imgpt":
            if t[0] == "li":                                        # take in the item's number
                b = {**b, "x": b["x"] - 20, "width": b["width"] + 20}
            pad = 0 if t[0] in ("cell", "row", "rows", "li") else 4      # rows and items touch each other
            pg.evaluate("r => __box(r)", {**b, "pad": pad, "side": 0 if t[0] == "cell" else 6})
            self.shot()

    def fade(self, seconds):
        a = np.frombuffer(self.last, np.uint8).astype(np.float32)
        k = round(seconds * FPS)
        for i in range(1, k + 1):
            self.put((a * (1 - i / k)).astype(np.uint8).tobytes())

    def close(self):
        self.enc.stdin.close()
        if self.enc.wait():
            raise SystemExit("ffmpeg failed")


def start_target(all_scenes, si):
    """Where scene si opens: the previous scene's bridge."""
    return ("top",) if si == 1 else next(s["bridge"] for s in all_scenes[si - 2] if "bridge" in s)


def check(stage, all_scenes):
    bad = 0
    for si, steps in enumerate(all_scenes, 1):
        stage.page.evaluate("y => { __outer.scrollTop = y; }", stage.goal(start_target(all_scenes, si)))
        for k, step in enumerate(steps):
            targets = [("at " + w, step[w]) for w in ("scroll", "bridge") if w in step] + step.get("cues", [])
            for what, t in targets:
                inner = t[0] if isinstance(t[0], tuple) else t
                try:
                    if what.startswith("at "):
                        stage.page.evaluate("y => { __outer.scrollTop = y; }", stage.goal(t))
                        stage.page.wait_for_timeout(150)
                    b = stage.box(inner)
                    txt = "" if inner[0].startswith("img") else re.sub(r"\s+", " ", stage.locate(inner).inner_text())[:70]
                    off = "" if stage.view["top"] <= b["y"] and b["y"] + b["height"] <= stage.view["bottom"] else "  [off screen]"
                    print(f"s{si}_{k} {what!r:24} y={b['y']:.0f} h={b['height']:.0f} {txt}{off}")
                except Exception as e:
                    bad += 1
                    print(f"s{si}_{k} {what!r} FAILED {inner}: {str(e)[:120]}")
            if any(w in step for w in ("scroll", "bridge")) or (k == 0):
                stage.page.wait_for_timeout(250)
                stage.page.screenshot(path=os.path.join(CHECK_DIR, f"s{si}_{k}.png"))
    print("targets failed:", bad)


def mmss(s):
    return f"{int(s) // 60}:{int(s) % 60:02d}"


def finish(video, track, out, starts, total, work):
    wav = os.path.join(work, "voice_track.wav")
    with wave.open(wav, "wb") as w:
        w.setnchannels(1); w.setsampwidth(2); w.setframerate(SR)
        w.writeframes((np.clip(track, -1, 1) * 32767).astype("<i2").tobytes())
    meta = [";FFMETADATA1", "title=STARE-PODS — High-Resolution Analysis from QL4 Pods"]
    if len(starts) == 9:
        for k in range(1, 10):
            meta += ["[CHAPTER]", "TIMEBASE=1/1000", f"START={int(starts[k] * 1000)}",
                     f"END={int((starts[k + 1] if k < 9 else total) * 1000)}", f"title={TITLES[k - 1]}"]
        listing = "\n".join(f"{mmss(starts[k])} {TITLES[k - 1]}" for k in range(1, 10))
        open(out[:-4] + "_chapters.txt", "w").write(listing + "\n")
        print(listing)
    mf = os.path.join(work, "chapters.ffmeta")
    open(mf, "w").write("\n".join(meta) + "\n")
    subprocess.run([FFMPEG, "-loglevel", "error", "-y", "-i", video, "-i", wav, "-i", mf, "-map", "0:v", "-map", "1:a",
                    "-map_metadata", "2", "-map_chapters", "2", "-c:v", "copy", "-af", "loudnorm=I=-16:TP=-1.5:LRA=11",
                    "-c:a", "aac", "-b:a", "160k", "-ar", str(SR), "-ac", "2", "-movflags", "+faststart", out], check=True)
    print(f"wrote {out}: {mmss(total)} ({total:.1f} s)")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--scenes", default="")
    ap.add_argument("--engine", choices=("kokoro", "say"), default="kokoro")
    ap.add_argument("--voice", default="af_heart")
    ap.add_argument("--speed", type=float, default=0.93)
    ap.add_argument("--clips", default="", help="folder of recorded clips named s<scene>_<step>.<ext>")
    ap.add_argument("--pause", type=float, default=3.5, help="silent hold on a table or figure, seconds")
    ap.add_argument("--work", default=os.path.join(REPO, ".scratch", "video_build_hr_v2"))
    ap.add_argument("--out", default="stare_pods_high_resolution_video_v2.mp4")
    ap.add_argument("--check", action="store_true", help="resolve every target and save stills; no video")
    ap.add_argument("--export-script", default="")
    a = ap.parse_args()
    work = os.path.abspath(a.work)
    CHECK_DIR = os.path.join(work, "check")
    os.makedirs(CHECK_DIR, exist_ok=True)
    SC = scenes(a.pause)
    wanted = [int(s) for s in a.scenes.split(",")] if a.scenes else list(range(1, 10))
    for steps in SC:                                    # every cue phrase must occur in its sentence
        for step in steps:
            for phrase, _ in step.get("cues", []):
                cue_fraction(step["say"], phrase)
    segs = [(si, k, s["say"]) for si in wanted for k, s in enumerate(SC[si - 1]) if "say" in s]
    if a.export_script:
        open(a.export_script, "w").write("\n\n".join(f"s{si}_{k}\n{speakable(t)}" for si, k, t in segs) + "\n")
        raise SystemExit(f"wrote {a.export_script}: {len(segs)} clips")
    if not a.check:
        clips = voice(segs, a, work)
        words, secs = sum(len(t.split()) for *_, t in segs), sum(len(c) for c in clips.values()) / SR
        print(f"voice: {len(segs)} clips, {words} words, {secs:.1f} s, {words / secs * 60:.0f} words a minute", flush=True)
    lab = Lab(work)
    try:
        with sync_playwright() as p:
            browser, page, view = open_lab(p)
            st = Stage(page, view)
            if a.check:
                check(st, SC)
            else:
                page.evaluate("y => { __outer.scrollTop = y; }", st.goal(start_target(SC, wanted[0])))
                page.wait_for_timeout(500)
                film = Film(st, os.path.join(work, "picture.mp4"))
                placed, starts = [], {}
                film.until(LEAD)
                for si in wanted:
                    starts[si] = 0.0 if si == wanted[0] else film.t
                    print(f"scene {si} at {mmss(film.t)}", flush=True)
                    for k, step in enumerate(SC[si - 1]):
                        if step.get("park"):
                            film.park()
                        if "scroll" in step:
                            film.scroll(step["scroll"])
                            film.until(film.t + 0.15)
                        if "pause" in step:
                            film.until(film.t + step["pause"])
                        if "say" in step:
                            clip = clips[si, k]
                            t0, dur = film.t, len(clip) / SR
                            placed.append((t0, clip))
                            if "bridge" in step:
                                film.until(t0 + min(0.7, dur * 0.3))
                                film.scroll(step["bridge"])
                            for frac, t in sorted(((cue_fraction(step["say"], ph), t) for ph, t in step.get("cues", [])), key=lambda c: c[0]):
                                film.until(t0 + max(0, frac * dur - 0.35))
                                film.point(t)
                            film.until(t0 + dur + 0.35)
                film.until(film.t + HOLD)
                film.fade(FADE)
                film.close()
                total = film.t
                track = np.zeros(int(total * SR) + SR, np.float32)
                for t0, clip in placed:
                    i = int(t0 * SR)
                    track[i:i + len(clip)] += clip
                json.dump({"starts": starts, "total": total, "clips": [(t, len(c) / SR) for t, c in placed], "voice": a.clips or a.voice,
                           "speed": a.speed}, open(os.path.join(work, "timeline.json"), "w"), indent=1)
                finish(os.path.join(work, "picture.mp4"), track[:int(total * SR)], os.path.join(REPO, a.out), starts, total, work)
            browser.close()
    finally:
        lab.close()
