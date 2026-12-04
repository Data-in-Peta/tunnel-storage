# Organization: Data in Peta
# Author: Arpana Shrivastva
"""Builds the Tunnel Storage user manual (PDF) from this script and images/.

Usage: python3 docs/manual/build_manual.py [output.pdf]
Default output: docs/tunnel-storage-user-manual.pdf
"""
import os
import sys
from datetime import date

from reportlab.graphics.shapes import Drawing, Group, Line, Polygon, Rect, String
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import mm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import (BaseDocTemplate, CondPageBreak, Flowable, Frame, Image, KeepTogether,
                                NextPageTemplate, PageBreak, PageTemplate, Paragraph, Spacer, Table,
                                TableStyle)
from reportlab.platypus.tableofcontents import TableOfContents

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
IMG = os.path.join(HERE, "images")
VERSION = open(os.path.join(ROOT, "VERSION")).read().strip()
ORG = "Data in Peta"
AUTHOR = "Arpana Shrivastva"
PRODUCT = "Tunnel Storage"
TITLE = f"{PRODUCT} User Manual"

# Brand: logo teal, dark header of the settings windows, readable teal for text.
TEAL = colors.HexColor("#00d8ca")
TEAL_DARK = colors.HexColor("#0f766e")
TEAL_SOFT = colors.HexColor("#e6fbf9")
INK = colors.HexColor("#1d2633")
MUTE = colors.HexColor("#5b6675")
NAVY = colors.HexColor("#1e293b")
LINE = colors.HexColor("#d5dbe3")
CODE_BG = colors.HexColor("#f3f5f8")
NOTE_BG = colors.HexColor("#fff7e0")
NOTE_LINE = colors.HexColor("#e8c25a")

FONTS = "/usr/share/fonts/truetype/dejavu"
pdfmetrics.registerFont(TTFont("Sans", f"{FONTS}/DejaVuSans.ttf"))
pdfmetrics.registerFont(TTFont("Sans-Bold", f"{FONTS}/DejaVuSans-Bold.ttf"))
pdfmetrics.registerFont(TTFont("Sans-Oblique", f"{FONTS}/DejaVuSans-Oblique.ttf"))
pdfmetrics.registerFont(TTFont("Mono", f"{FONTS}/DejaVuSansMono.ttf"))
pdfmetrics.registerFont(TTFont("Mono-Bold", f"{FONTS}/DejaVuSansMono-Bold.ttf"))
pdfmetrics.registerFontFamily("Sans", normal="Sans", bold="Sans-Bold", italic="Sans-Oblique", boldItalic="Sans-Bold")
pdfmetrics.registerFontFamily("Mono", normal="Mono", bold="Mono-Bold", italic="Mono", boldItalic="Mono-Bold")

ST = {
    "body": ParagraphStyle("body", fontName="Sans", fontSize=9.6, leading=14, textColor=INK, spaceAfter=6),
    "h1": ParagraphStyle("h1", fontName="Sans-Bold", fontSize=20, leading=25, textColor=NAVY, spaceBefore=4, spaceAfter=10),
    "h2": ParagraphStyle("h2", fontName="Sans-Bold", fontSize=13.5, leading=18, textColor=TEAL_DARK, spaceBefore=12, spaceAfter=6),
    "h3": ParagraphStyle("h3", fontName="Sans-Bold", fontSize=10.8, leading=15, textColor=NAVY, spaceBefore=8, spaceAfter=4),
    "cell": ParagraphStyle("cell", fontName="Sans", fontSize=8.6, leading=11.6, textColor=INK),
    "cellb": ParagraphStyle("cellb", fontName="Sans-Bold", fontSize=8.6, leading=11.6, textColor=colors.white),
    "code": ParagraphStyle("code", fontName="Mono", fontSize=8.2, leading=11.2, textColor=INK),
    "caption": ParagraphStyle("caption", fontName="Sans-Oblique", fontSize=8.4, leading=11, textColor=MUTE, alignment=TA_CENTER, spaceBefore=3, spaceAfter=10),
    "bullet": ParagraphStyle("bullet", fontName="Sans", fontSize=9.6, leading=14, textColor=INK, leftIndent=14, bulletIndent=3, spaceAfter=3),
    "label": ParagraphStyle("label", fontName="Sans-Bold", fontSize=9.2, leading=13, textColor=TEAL_DARK, spaceBefore=4, spaceAfter=2),
    "toc1": ParagraphStyle("toc1", fontName="Sans-Bold", fontSize=10.5, leading=17, textColor=NAVY),
    "toc2": ParagraphStyle("toc2", fontName="Sans", fontSize=9.4, leading=14, leftIndent=16, textColor=INK),
}
CONTENT_W = A4[0] - 2 * 20 * mm


def esc(s):
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def P(text, style="body"):
    return Paragraph(text, ST[style])


def code(text):
    """Inline code: monospace, dark teal."""
    return f'<font face="Mono" color="#0f5f59">{esc(text)}</font>'


def C(s):
    """Converts `backtick` spans to inline code."""
    parts = s.split("`")
    return "".join(code(p) if i % 2 else p for i, p in enumerate(parts))


def B(items):
    return [Paragraph(C(t), ST["bullet"], bulletText="•") for t in items]


def steps(items):
    return [Paragraph(C(t), ST["bullet"], bulletText=f"{i}.") for i, t in enumerate(items, 1)]


def block(text):
    """A command block on a light background."""
    raw = text.strip("\n").split("\n")
    lines = "<br/>".join(esc(l).replace(" ", "&nbsp;") for l in raw)
    # Shrink wide examples so that no line wraps.
    style = ST["code"]
    widest = max(pdfmetrics.stringWidth(l, "Mono", style.fontSize) for l in raw)
    avail = CONTENT_W - 18
    if widest > avail:
        size = max(6.0, style.fontSize * avail / widest)
        style = ParagraphStyle("codefit", parent=style, fontSize=size, leading=size * 1.36)
    t = Table([[Paragraph(lines, style)]], colWidths=[CONTENT_W])
    t.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, -1), CODE_BG), ("BOX", (0, 0), (-1, -1), 0.5, LINE),
                           ("LEFTPADDING", (0, 0), (-1, -1), 8), ("RIGHTPADDING", (0, 0), (-1, -1), 8),
                           ("TOPPADDING", (0, 0), (-1, -1), 6), ("BOTTOMPADDING", (0, 0), (-1, -1), 6)]))
    return [t, Spacer(1, 7)]


def note(text, title="Note"):
    t = Table([[Paragraph(f"<b>{title}:</b> {C(text)}", ST["body"])]], colWidths=[CONTENT_W])
    t.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, -1), NOTE_BG), ("LINEBEFORE", (0, 0), (0, -1), 3, NOTE_LINE),
                           ("LEFTPADDING", (0, 0), (-1, -1), 9), ("RIGHTPADDING", (0, 0), (-1, -1), 8),
                           ("TOPPADDING", (0, 0), (-1, -1), 6), ("BOTTOMPADDING", (0, 0), (-1, -1), 1)]))
    return [t, Spacer(1, 8)]


def table(header, rows, widths):
    data = [[Paragraph(h, ST["cellb"]) for h in header]]
    data += [[Paragraph(C(c), ST["cell"]) for c in r] for r in rows]
    t = Table(data, colWidths=[w * CONTENT_W for w in widths], repeatRows=1)
    style = [("BACKGROUND", (0, 0), (-1, 0), NAVY), ("VALIGN", (0, 0), (-1, -1), "TOP"),
             ("LINEBELOW", (0, 0), (-1, -1), 0.4, LINE), ("BOX", (0, 0), (-1, -1), 0.4, LINE),
             ("LEFTPADDING", (0, 0), (-1, -1), 5), ("RIGHTPADDING", (0, 0), (-1, -1), 5),
             ("TOPPADDING", (0, 0), (-1, -1), 4), ("BOTTOMPADDING", (0, 0), (-1, -1), 4)]
    for i in range(1, len(data)):
        if i % 2 == 0:
            style.append(("BACKGROUND", (0, i), (-1, i), colors.HexColor("#f7f9fb")))
    t.setStyle(TableStyle(style))
    return [t, Spacer(1, 9)]


def figure(name, caption, width=CONTENT_W):
    from PIL import Image as PImage
    path = os.path.join(IMG, name)
    w, h = PImage.open(path).size
    img = Image(path, width=width, height=width * h / w)
    framed = Table([[img]], colWidths=[width + 2])
    framed.setStyle(TableStyle([("BOX", (0, 0), (-1, -1), 0.6, LINE), ("LEFTPADDING", (0, 0), (-1, -1), 0),
                                ("RIGHTPADDING", (0, 0), (-1, -1), 0), ("TOPPADDING", (0, 0), (-1, -1), 0),
                                ("BOTTOMPADDING", (0, 0), (-1, -1), 0)]))
    return [KeepTogether([framed, P(caption, "caption")])]


class Heading(Paragraph):
    """A heading that feeds the table of contents and the PDF bookmarks."""

    def __init__(self, text, level):
        super().__init__(text, ST["h1" if level == 0 else "h2"])
        self.toc_level = level
        self.toc_text = text


def H1(text):
    return [PageBreak(), Heading(text, 0), HRule()]


def H2(text):
    return [CondPageBreak(38 * mm), Heading(text, 1)]


def H3(text):
    return [P(text, "h3")]


class HRule(Flowable):
    def wrap(self, aw, ah):
        self.aw = aw
        return aw, 8

    def draw(self):
        self.canv.setStrokeColor(TEAL)
        self.canv.setLineWidth(2)
        self.canv.line(0, 6, 46 * mm, 6)


def architecture():
    """Storages and clients connect out to the public relay."""
    w, h = CONTENT_W, 64 * mm
    d = Drawing(w, h)

    def box(x, y, bw, bh, title, sub, fill, stroke, tcol=INK):
        g = Group()
        g.add(Rect(x, y, bw, bh, rx=6, ry=6, fillColor=fill, strokeColor=stroke, strokeWidth=1))
        g.add(String(x + bw / 2, y + bh - 15, title, fontName="Sans-Bold", fontSize=9, fillColor=tcol, textAnchor="middle"))
        for i, line in enumerate(sub):
            g.add(String(x + bw / 2, y + bh - 28 - i * 11, line, fontName="Sans", fontSize=7.4, fillColor=MUTE, textAnchor="middle"))
        d.add(g)

    def arrow(x1, y1, x2, y2, label=None):
        d.add(Line(x1, y1, x2, y2, strokeColor=TEAL_DARK, strokeWidth=1.3))
        import math
        a = math.atan2(y2 - y1, x2 - x1)
        s = 6
        d.add(Polygon([x2, y2, x2 - s * math.cos(a - 0.4), y2 - s * math.sin(a - 0.4),
                       x2 - s * math.cos(a + 0.4), y2 - s * math.sin(a + 0.4)], fillColor=TEAL_DARK, strokeColor=TEAL_DARK))
        if label:
            d.add(String((x1 + x2) / 2, (y1 + y2) / 2 + 4, label, fontName="Sans", fontSize=6.8, fillColor=TEAL_DARK, textAnchor="middle"))

    bw, bh = 118, 46
    # Storages (left)
    box(0, h - bh - 4, bw, bh, "storage  “nas”", ["shares /data/projects", "main copy"], colors.white, LINE)
    box(0, 8, bw, bh, "storage  “backup”", ["replica: keeps copies", "of what clients write"], colors.white, LINE)
    # Relay (centre)
    rx, rw, rh = w / 2 - 70, 140, 62
    ry = h / 2 - rh / 2
    box(rx, ry, rw, rh, "server  (public relay)", ["public IP, TCP port 7443", "passes encrypted traffic,", "never stores files"], TEAL_SOFT, TEAL, NAVY)
    # Clients (right)
    box(w - bw, h - bh - 4, bw, bh, "client  Linux PC", ["~/StorageTunnel/Projects", "Alice"], colors.white, LINE)
    box(w - bw, 8, bw, bh, "client  Windows PC", ["drive R: “Team Projects”", "Bob"], colors.white, LINE)
    # Outbound connections towards the relay
    arrow(bw, h - bh / 2 - 4, rx, ry + rh - 12, "outbound")
    arrow(bw, 8 + bh / 2, rx, ry + 12, "outbound")
    arrow(w - bw, h - bh / 2 - 4, rx + rw, ry + rh - 12, "outbound")
    arrow(w - bw, 8 + bh / 2, rx + rw, ry + 12, "outbound")
    return [d, P("Figure 1 – Every machine connects <b>out</b> to the relay; no inbound ports are needed at the storages or the PCs.", "caption")]


class Manual(BaseDocTemplate):
    def __init__(self, path):
        super().__init__(path, pagesize=A4, leftMargin=20 * mm, rightMargin=20 * mm, topMargin=24 * mm,
                         bottomMargin=20 * mm, title=TITLE, author=f"{AUTHOR}, {ORG}", subject=f"{PRODUCT} {VERSION}",
                         creator=ORG, keywords="Tunnel Storage, Data in Peta, user manual")
        frame = Frame(self.leftMargin, self.bottomMargin, self.width, self.height, id="f")
        self.addPageTemplates([PageTemplate("cover", [frame], onPage=self.cover),
                               PageTemplate("body", [frame], onPage=self.page)])

    def beforeDocument(self):
        self._hn = 0  # heading keys must be the same in every layout pass

    def afterFlowable(self, f):
        if isinstance(f, Heading):
            self._hn = getattr(self, "_hn", 0) + 1
            key = f"h{self._hn}"
            self.canv.bookmarkPage(key)
            self.canv.addOutlineEntry(f.toc_text, key, level=f.toc_level, closed=f.toc_level > 0)
            self.notify("TOCEntry", (f.toc_level, f.toc_text, self.page, key))

    @staticmethod
    def cover(c, doc):
        W, H = A4
        c.saveState()
        c.setFillColor(NAVY)
        c.rect(0, H - 118 * mm, W, 118 * mm, stroke=0, fill=1)
        c.setFillColor(TEAL)
        c.rect(0, H - 121 * mm, W, 3 * mm, stroke=0, fill=1)
        c.drawImage(os.path.join(IMG, "logo.png"), 20 * mm, H - 62 * mm, 34 * mm, 34 * mm, mask="auto")
        c.setFillColor(TEAL)
        c.setFont("Sans-Bold", 13)
        c.drawString(60 * mm, H - 38 * mm, ORG.upper())
        c.setFillColor(colors.white)
        c.setFont("Sans-Bold", 34)
        c.drawString(60 * mm, H - 52 * mm, PRODUCT)
        c.setFont("Sans", 20)
        c.setFillColor(colors.HexColor("#cbd5e1"))
        c.drawString(20 * mm, H - 86 * mm, "User Manual")
        c.setFont("Sans", 11.5)
        c.drawString(20 * mm, H - 96 * mm, "Share storage folders with PCs anywhere, as ordinary drives,")
        c.drawString(20 * mm, H - 102.5 * mm, "through one public relay, with no VPN and no open ports.")
        c.setFillColor(INK)
        c.setFont("Sans-Bold", 11)
        y = H - 145 * mm
        for k, v in [("Version", VERSION), ("Published", date.today().strftime("%B %Y")), ("Organization", ORG), ("Author", AUTHOR)]:
            c.setFillColor(MUTE)
            c.setFont("Sans", 10)
            c.drawString(20 * mm, y, k)
            c.setFillColor(INK)
            c.setFont("Sans-Bold", 11)
            c.drawString(55 * mm, y, v)
            y -= 9 * mm
        c.setFillColor(MUTE)
        c.setFont("Sans", 8.5)
        c.drawString(20 * mm, 22 * mm, f"© {date.today().year} {ORG}. Licensed under the Apache License 2.0; redistributions must credit “{ORG}”.")
        c.restoreState()

    @staticmethod
    def page(c, doc):
        W, H = A4
        c.saveState()
        c.drawImage(os.path.join(IMG, "logo.png"), 20 * mm, H - 15.5 * mm, 7 * mm, 7 * mm, mask="auto")
        c.setFont("Sans-Bold", 8.5)
        c.setFillColor(TEAL_DARK)
        c.drawString(29.5 * mm, H - 11.4 * mm, ORG.upper())
        c.setFont("Sans", 8.5)
        c.setFillColor(MUTE)
        c.drawString(29.5 * mm, H - 14.9 * mm, f"{PRODUCT} {VERSION} – User Manual")
        c.setStrokeColor(LINE)
        c.setLineWidth(0.6)
        c.line(20 * mm, H - 18 * mm, W - 20 * mm, H - 18 * mm)
        c.line(20 * mm, 14 * mm, W - 20 * mm, 14 * mm)
        c.setFont("Sans", 8)
        c.drawString(20 * mm, 9.5 * mm, f"© {date.today().year} {ORG} · Author: {AUTHOR}")
        c.drawRightString(W - 20 * mm, 9.5 * mm, f"Page {doc.page}")
        c.restoreState()


def content():
    s = [NextPageTemplate("body"), PageBreak()]

    # ---------------------------------------------------------------- contents
    s += [P("Contents", "h1"), HRule()]
    toc = TableOfContents()
    toc.levelStyles = [ST["toc1"], ST["toc2"]]
    toc.dotsMinLevel = 0
    s += [toc]

    # ---------------------------------------------------------- 1 introduction
    s += H1("1  Introduction")
    s += [P(C(f"{PRODUCT} by <b>{ORG}</b> makes folders on storage machines available on PCs anywhere – at the office, at home or in another branch – as ordinary drives. A PC sees each shared folder as a partition: a drive letter such as <b>R:</b> on Windows, or a folder on Linux. Explorer and other programs show the storage's real size, used and free space."))]
    s += [P(C("All machines connect <b>out</b> to one public relay server. Storages and PCs can therefore sit behind routers, NAT and firewalls: no VPN and no inbound ports are needed at either end. The relay passes traffic along but never stores files, and with end-to-end encryption it cannot read them either."))]
    s += architecture()
    s += H2("1.1  The three programs")
    s += table(["Program", "Runs on", "What it does"], [
        ["`server`", "One public Linux machine", "The relay. Knows which machines are online, passes traffic between them, never stores files."],
        ["`storage`", "Each machine with folders to share (Linux or Windows)", "Shares its folders with the PCs it has granted, read-write or read-only."],
        ["`client`", "Each PC that uses the folders (Linux or Windows)", "Shows the granted folders as drives and offers command-line transfers."],
    ], [0.15, 0.3, 0.55])
    s += [P(C("Each program runs in the foreground (`run`) or as a background service (`install`) that starts at boot and restarts by itself. Services and packages are named `storage-tunnel-server`, `storage-tunnel-storage` and `storage-tunnel-client`."))]
    s += H2("1.2  Highlights")
    s += B([
        "<b>Drives on every PC</b> – the first free letter from R: on Windows, a folder under `~/StorageTunnel` (or `/mnt`) on Linux, with the storage's real size and free space.",
        "<b>Access control on the storage</b> – each folder lists the PCs that may use it, read-write or read-only per PC. PCs that are not listed see nothing.",
        "<b>End-to-end encryption</b> (TLS 1.3, AES-GCM with hardware acceleration) between storage and PC; the relay only sees encrypted bytes.",
        "<b>Direct office connections</b> – a PC on the same network as a storage connects straight to it and falls back to the relay when that fails.",
        "<b>Replicas</b> – a second storage receives a copy of everything PCs create or write; copies it missed while offline are caught up later.",
        "<b>Disk guard</b> – a folder is only served from the disk it was shared from, so an unmounted disk never fills the system disk.",
        "<b>Recovery</b> – everything reconnects by itself after reboots, relay restarts and network loss; an optional backup relay takes over within seconds.",
        "<b>Monitoring and alerts</b>, signed automatic updates, packages for Linux and archives for Windows, and a settings window for people who prefer not to use the command line.",
    ])
    s += H2("1.3  Words used in this manual")
    s += table(["Term", "Meaning"], [
        ["Relay / server", "The public machine running `server`. Everything connects to it."],
        ["Storage", "A machine running `storage` that shares one or more folders."],
        ["Client / PC", "A machine running `client` that uses shared folders as drives."],
        ["ID", "Every storage and PC has an ID such as `TO2K-QRAQ-O2WZ-57QK-BZLF`, derived from its own key. A storage grants access by ID. IDs are not secret: they can be read out over the phone."],
        ["Share", "A folder a storage shares, with its list of PCs and their access."],
        ["Replica", "A storage that keeps copies of another storage's folder."],
        ["Folder-Replica-ID", "A <b>secret</b> per shared folder. A storage that knows it may keep copies of that folder."],
    ], [0.24, 0.76])
    s += [P(C("The examples use a small company: storage <b>nas</b> shares the folder <b>projects</b>; storage <b>backup</b> keeps a copy of it; <b>Alice</b> works on a Linux laptop and <b>Bob</b> on a Windows PC. The relay's address is `203.0.113.10`."))]

    # --------------------------------------------------------- 2 before you start
    s += H1("2  Before you start")
    s += H2("2.1  Requirements")
    s += table(["Machine", "Operating system", "Network", "Other"], [
        ["Relay (`server`)", "Linux, 64-bit (x86 or ARM)", "Public IP address or name; inbound TCP <b>7443</b>", "–"],
        ["Storage", "Linux or Windows, 64-bit", "Outbound TCP 7443 to the relay", "Disk space for the shared folders"],
        ["Client PC", "Linux or Windows, 64-bit", "Outbound TCP 7443 to the relay", "Drive support (included, see 3.3)"],
    ], [0.17, 0.25, 0.33, 0.25])
    s += [P(C("Each program is a single file of about 8–10 MB with no other runtime requirements. A storage and a client on the same network can also talk directly over TCP 7444; this is optional and automatic."))]
    s += H2("2.2  What to download")
    s += [P(C("Download the release from the project's <b>Releases</b> page on GitHub (`github.com/Data-in-Peta/tunnel-storage`)."))]
    s += table(["File", "Use it for"], [
        ["`storage-tunnel-<role>_<version>_amd64.deb` / `_arm64.deb`", "Debian and Ubuntu: installs one program (`server`, `storage` or `client`)."],
        ["`storage-tunnel-<role>-<version>-1.x86_64.rpm` / `.aarch64.rpm`", "Red Hat, Rocky, Alma, Fedora, SUSE."],
        ["`storage-tunnel-<version>-linux-amd64.tar.gz` / `-linux-arm64.tar.gz`", "Any Linux: all programs, drive support installer, example settings, LICENSE and NOTICE."],
        ["`storage-tunnel-<version>-windows-amd64.zip`", "Windows: `storage.exe`, `client.exe`, drive support installer, examples, LICENSE and NOTICE."],
        ["`<role>-<os>-<arch>` single programs, `manifest.json`, `manifest.sig`", "Signed release for automatic updates through the relay (chapter 9.3)."],
        ["Source code (zip, tar.gz)", "The complete source code under the Apache License 2.0."],
    ], [0.5, 0.5])
    s += note("`manifest.json` lists the SHA-256 checksum of every program and is signed by Data in Peta (`manifest.sig`). The programs only install updates whose signature and checksums match.", "Authenticity")
    s += H2("2.3  Plan your setup")
    s += steps([
        "Pick the relay machine (a small cloud server is enough; it only passes traffic). Open TCP 7443 in its firewall.",
        "List the folders to share, which storage machine holds each, and which PCs need read-write or read-only access.",
        "Decide whether you want a <b>replica</b> (a live copy on a second machine) and whether to switch on <b>end-to-end encryption</b> (recommended whenever data crosses the internet).",
    ])

    # ------------------------------------------------------------- 3 installation
    s += H1("3  Installation")
    s += H2("3.1  Linux with a package")
    s += block("""
sudo apt install ./storage-tunnel-client_1.0.1_amd64.deb     # Debian, Ubuntu
sudo dnf install ./storage-tunnel-client-1.0.1-1.x86_64.rpm  # Red Hat family
""")
    s += [P(C("The package places the program in `/opt/storage-tunnel/bin`, adds the command `storage-tunnel-client` (and the short name `client` in new login shells) and, for the client, the drive support it needs. Install the `server` package on the relay and the `storage` package on each storage the same way. Setting up comes next (chapter 4)."))]
    s += H2("3.2  Linux from the archive")
    s += block("""
tar xzf storage-tunnel-1.0.1-linux-amd64.tar.gz
cd storage-tunnel-1.0.1-linux-amd64
sudo mkdir -p /opt/storage-tunnel/bin
sudo cp server storage client /opt/storage-tunnel/bin/
export PATH=$PATH:/opt/storage-tunnel/bin
sudo ./install-deps.sh          # client PCs only: drive support, works offline
""")
    s += H2("3.3  Windows")
    s += steps([
        "Extract `storage-tunnel-1.0.1-windows-amd64.zip`.",
        "Create `C:\\Program Files\\storage-tunnel\\bin` and copy `client.exe` (on PCs) or `storage.exe` (on storages) into it.",
        "On client PCs, run `install-deps.cmd` <b>as Administrator</b> once. It installs the Windows drive support from the archive, without internet access.",
        "Open a Command Prompt as Administrator in that folder for the next steps, or double-click the program to open its settings window (chapter 5).",
    ])
    s += note("The Windows programs are not code-signed yet, so SmartScreen may ask for confirmation the first time. Choose <i>More info → Run anyway</i> if the file came from the official release page.", "Windows SmartScreen")
    s += H2("3.4  Where things are kept")
    s += table(["", "Linux (service as root)", "Linux (as a user)", "Windows"], [
        ["Settings", "`/etc/storage-tunnel/<role>.yaml`", "`~/.config/storage-tunnel/<role>.yaml`", "`C:\\ProgramData\\storage-tunnel\\<role>.yaml`"],
        ["Logs", "`/var/log/storage-tunnel/`", "`~/.local/state/storage-tunnel/logs/`", "`C:\\ProgramData\\storage-tunnel\\logs\\`"],
        ["Drives (client)", "`/mnt/<name>`", "`~/StorageTunnel/<name>`", "First free letter from R:"],
    ], [0.16, 0.28, 0.28, 0.28])
    s += [P(C("Every command accepts `-config <file>` to use another settings file. `<program> help` lists all commands, and `<program> <command> -h` shows a command's options."))]

    # -------------------------------------------------------------- 4 quick start
    s += H1("4  Quick start")
    s += [P(C("This chapter sets up the example: relay `203.0.113.10`, storage <b>nas</b> sharing `/data/projects`, Alice's Linux laptop and Bob's Windows PC. It takes about ten minutes."))]
    s += H2("Step 1 – The relay")
    s += block("""
sudo server init -public 203.0.113.10     # settings, certificate and key
sudo server install                       # background service
server status                             # who is connected
""")
    s += H2("Step 2 – Each PC: get its ID")
    s += block("""
client init -server 203.0.113.10
    This PC's client ID:  NWO3-CUBA-ELAB-CSPZ-U4AA
""")
    s += [P(C("On Windows run the same command in an Administrator prompt, or open the settings window and choose <i>Connect to a server</i>. Send the ID to whoever manages the storage."))]
    s += H2("Step 3 – The storage: share the folder")
    s += block("""
storage share /data/projects \\
    -client "NWO3-CUBA-ELAB-CSPZ-U4AA=Projects" \\
    -client "TO2K-QRAQ-O2WZ-57QK-BZLF=Team Projects" \\
    -server 203.0.113.10
storage encrypt on                        # recommended: end-to-end encryption
sudo storage install                      # background service
""")
    s += [P(C("`share` creates the folder if it does not exist and prints the folder's <b>Folder-Replica-ID</b> – keep it secret (it is only needed for replicas, step 5). The text after `=` is the drive name that PC will see."))]
    s += H2("Step 4 – Each PC: start the service")
    s += block("""
sudo client install       # Linux: ~/StorageTunnel/Projects appears
client install            # Windows (Administrator): drive R: "Team Projects" appears
""")
    s += [P(C("That's it. PCs add newly granted folders by themselves, so granting another PC later only needs step 3 on the storage."))]
    s += H2("Step 5 (optional) – A replica on a second storage")
    s += block("""
storage replicate /data/projects-copy \\
    -replica-id <Folder-Replica-ID from step 3> -server 203.0.113.10
storage encrypt on
sudo storage install
""")
    s += [P(C("Within ten seconds every PC starts copying what it creates and writes in that folder to the replica as well."))]
    s += H2("Check that it works")
    s += block("""
$ client storages
STORAGE  STATUS  ROUTE  ENCRYPTION                  SHARE     DRIVE                MOUNT        REPLICAS
nas      online  relay  AES-128-GCM (hardware AES)  projects  Team Projects        R:           backup
nas      online  relay  AES-128-GCM (hardware AES)  archive   Archive (read-only)  S:           -

$ client df
STORAGE  DRIVE          SIZE    USED   FREE    USE%  MOUNT
nas      Team Projects  468.0G  80.7G  363.4G  17%   R:
nas      Archive        468.0G  80.7G  0B      17%   S:
""")
    s += [P(C("A read-only drive shows 0 B free because nothing can be written to it."))]

    # ---------------------------------------------------------- 5 settings window
    s += H1("5  The settings window")
    s += [P(C("Everything in chapter 4 can also be done in a window instead of the command line. Open it with `storage gui` or `client gui`, or double-click `storage.exe` / `client.exe` on Windows. It asks for administrator rights (the settings and the service need them) and opens as an app window in the browser. It is only reachable from the same computer, protected by a one-time token, and closes when you close the window."))]
    s += H2("5.1  Storage window")
    s += figure("storage-1.png", "Figure 2 – Storage window, <b>Shared folders</b>: the storage's ID, each folder with its disk state, its secret Folder-Replica-ID and the PCs allowed to use it.")
    s += table(["Area", "What you can do"], [
        ["Header", "Copy the <b>Storage ID</b>; see the storage's name, relay and version."],
        ["Background service", "Install the service, or see whether it runs and restart it."],
        ["Share a folder…", "Pick a folder and the PCs that may use it, with drive name and access per PC."],
        ["Keep copies of another storage's folder…", "Become a replica: paste that folder's Folder-Replica-ID."],
        ["Per folder", "Show or copy the Folder-Replica-ID; <i>Add client…</i>, <i>Edit</i> (drive name, read-only), <i>Remove</i>; <i>Stop sharing</i>."],
    ], [0.3, 0.7])
    s += figure("storage-2.png", "Figure 3 – Storage window, <b>Settings</b>: name, relay and backup relays, end-to-end encryption, compression, direct office connections and updates.")
    s += H2("5.2  Client window")
    s += figure("client-1.png", "Figure 4 – Client window, <b>Storages &amp; drives</b>: the PC's ID and every folder it may use, where it is mounted, the access and whether copies go to a replica.")
    s += table(["Area", "What you can do"], [
        ["Header", "Copy the <b>Client ID</b> to send it to the storage's administrator."],
        ["Per storage", "<i>Rename…</i> the storage as shown on this PC, or <i>Remove</i> it."],
        ["Per folder", "<i>Change…</i> the drive letter or mount folder, or stop mounting the folder on this PC."],
        ["Settings tab", "Name, relay, backup relays, add new storages automatically, compression, direct connections, parallel transfers, updates."],
        ["Status tab", "<i>Check now</i> asks the relay what is online; shows which settings file is used."],
    ], [0.3, 0.7])
    s += figure("client-2.png", "Figure 5 – Client window, <b>Settings</b>.")
    s += [P(C("Changes are saved to the same settings file the service uses, and the running service applies them by itself: drive changes at once, connection settings after a quick reconnect."))]

    # ---------------------------------------------------------------- 6 use cases
    s += H1("6  Use cases")
    s += [P(C("Each use case describes a situation, the steps to set it up and the result. Commands are shown for Linux; on Windows use the same commands in an Administrator prompt, or the settings window."))]

    def uc(n, title, situation, steps_list, result, cmd=None, extra=None):
        out = [CondPageBreak(55 * mm), Heading(f"6.{n}  {title}", 1)]
        out += [P("Situation", "label"), P(C(situation))]
        out += [P("Steps", "label")] + steps(steps_list)
        if cmd:
            out += [Spacer(1, 3)] + block(cmd)
        out += [P("Result", "label"), P(C(result))]
        if extra:
            out += note(extra)
        return out

    s += uc(1, "Reach office data from anywhere without a VPN",
            "The company's files are on a storage machine in the office or a data centre. Staff at home and in a branch office need them, but nobody wants to run a VPN or open ports on the office router.",
            ["Rent a small public Linux server and set it up as the relay (`server init`, `server install`).",
             "On the storage, share the folder with the staff PCs' IDs and install the service.",
             "On each PC, `client init -server <relay>` and `client install`."],
            "Every machine only makes outbound connections to the relay. The folder appears as a drive on each PC, wherever it is, and reconnects by itself after sleep, reboots or network changes.")
    s += uc(2, "One folder as a drive on many PCs",
            "A project folder should appear as a drive on every team member's PC, with a name that makes sense to each of them.",
            ["Collect each PC's ID (`client id`, or the header of the client window).",
             "Grant them all in one command; the text after `=` is the drive name that PC sees."],
            "Each PC shows the folder under its own name, for example <i>Projects</i> for Alice and <i>Team Projects</i> for Bob. Granting more PCs later is the same command; PCs pick up new folders automatically.",
            cmd='storage share /data/projects -client "NWO3-CUBA-ELAB-CSPZ-U4AA=Projects" \\\n                             -client "TO2K-QRAQ-O2WZ-57QK-BZLF=Team Projects"')
    s += uc(3, "Some people may only read",
            "Auditors and trainees should open and copy files from the archive but never change or delete anything.",
            ["Grant them with `-read-only` (applies to the PCs in that command), or use <i>Edit → read-only</i> in the storage window.",
             "To make a whole folder read-only for everyone, set `read_only: true` on the share."],
            "On a read-only drive, files can be listed, opened and copied, but creating, changing, renaming and deleting are refused with a permission error (Linux reports “Read-only file system”). Everything else on the PC is unaffected.",
            cmd='storage share /data/archive -name archive -read-only -client "TO2K-QRAQ-O2WZ-57QK-BZLF=Archive"')
    s += uc(4, "Several folders and several storages on one PC",
            "Bob needs the project folder from the office storage, the archive from the same machine and the scans from a second storage in the warehouse.",
            ["Run `storage share` once per folder on each storage, each time granting Bob's ID.",
             "Nothing to do on Bob's PC: it mounts every folder granted to it."],
            "Bob sees one drive per folder (R:, S:, T: … on Windows), each with its own name, size and free space. `client storages` lists them all with their state.")
    s += uc(5, "Keep a live copy on a second machine",
            "The project data must survive the loss of the main storage. A second machine, possibly in another building, should hold a current copy.",
            ["On the main storage, copy the folder's <b>Folder-Replica-ID</b> (`storage list` or <i>Show</i>/<i>Copy</i> in the storage window).",
             "On the second machine run `storage replicate` with that ID and install the service.",
             "Switch on encryption on both machines (`storage encrypt on`)."],
            "Within ten seconds every PC sends each new folder and file and every write to the main storage <b>and</b> to the replica. If the replica is offline, the PCs remember what it missed – on disk, so it survives reboots – and copy it when the replica is back. `client verify-replicas -fix` compares a whole folder and repairs any difference.",
            cmd="storage replicate /data/projects-copy -replica-id RFWV-MMGL-GOJG-T6GD-PBHU-2FB7-M567-YIVD-U6ZN",
            extra="A replica is a safety copy, not a mirror: deletions are not copied (the replica keeps the file), and after a rename the replica keeps the old name and also receives the new one. Several replicas can use the same ID.")
    s += uc(6, "Only approved machines may hold copies",
            "Even if a Folder-Replica-ID leaks, no unknown machine may start collecting copies of the folder.",
            ["Note the Storage IDs of the approved replica machines (`storage id`).",
             "On the main storage, list them under `replica_allow` for that share."],
            "Only the listed storages are accepted as replicas. Any other machine that presents the ID is ignored silently, so it learns nothing.",
            cmd="shares:\n  - name: projects\n    replica_allow: [Z4JX-HZ3Q-UXGU-WWJN-VGWB]")
    s += uc(7, "Report a smaller size than the disk has",
            "A folder lives on a large shared disk, but its users should see – and plan with – a 500 GB allowance.",
            ["Set `quota_bytes` on the share (for example `quota_bytes: 500000000000`)."],
            "PCs show 500 GB as the drive's size, with used and free space measured against it.")
    s += uc(8, "Maximum speed in the office",
            "A storage and its PCs are in the same building on a trusted network, and large files must open as fast as possible.",
            ["Nothing to set up: PCs connect <b>directly</b> to a storage on the same network (TCP 7444) and only use the relay when that fails.",
             "On a fully trusted network you may switch off the end-to-end layer with `storage encrypt off`. Direct connections are still protected by TLS."],
            "`client storages` shows `ROUTE direct`. Throughput is limited only by the office network and the disks. Use `client bench` to measure it; the example output below was measured with storage and client on the same machine, so real networks give lower figures.",
            cmd="$ client bench -size 16 -files 2\nEncryption:  AES-128-GCM (hardware AES)\nParallelism: 8 workers over 8 connection(s) to the server\n\nTEST                   DATA        TIME   SPEED\nlarge file upload      16.0M       40ms   392.66 MiB/s\nlarge file download    16.0M       30ms   493.13 MiB/s   verified\nsmall files upload     2 x 64.0K     0s   103.74 MiB/s\nsmall files download   2 x 64.0K     0s   125.00 MiB/s")
    s += uc(9, "Slow, metered or unreliable internet links",
            "A branch office has a slow or metered line that sometimes drops in the middle of large transfers.",
            ["Keep the client's compression at `auto` (default): data through the relay is compressed when that saves at least 10 %. Use `on` to compress on direct links too.",
             "Nothing else to do: interrupted uploads and downloads of large files resume where they stopped."],
            "Less data crosses the line, and a dropped connection costs only the part that was in flight. Files that do not compress (video, archives) are sent as they are.")
    s += uc(10, "Scripts and bulk transfers without a drive",
             "A nightly job must upload exports to the storage and download reports, on a server where no drive is mounted.",
             ["Use the client's file commands. With several storages or folders, choose one with `-storage` and `-share`.",
              "If the storage is offline, `put`, `mkdir` and `rm` are queued and delivered when it is back (`client queue` shows them; `client sync` delivers now)."],
             "Transfers run with 8 parallel workers and survive storage downtime.",
             cmd="client put /exports/2026-12-04.csv /incoming/\nclient get /reports/q3-summary.txt ./\nclient ls /designs\nclient mkdir /incoming/2026/12\nclient rm /incoming/old.csv")
    s += uc(11, "Add a new employee, remove a leaving one",
             "Staff changes: a new colleague needs the project drive; a leaving colleague must lose access at once.",
             ["New PC: `client init -server <relay>` and `client install` on the PC; send its ID to the storage administrator.",
              "Grant: `storage share /data/projects -client \"<ID>=Projects\"` (or <i>Add client…</i> in the storage window).",
              "Revoke: `storage unshare projects -client <ID>` (or <i>Remove</i> next to the PC)."],
             "A running storage applies both changes by itself, without a restart. A removed PC can no longer list, read or write the folder, even if it stays connected.")
    s += uc(12, "Only known machines may connect to the relay",
             "The relay is on the internet. Only the company's own storages and PCs should be able to connect at all.",
             ["List the allowed IDs under `allow` in the relay's `server.yaml`. The relay reloads the list while it runs."],
             "Machines whose ID is not listed are refused at the door. Independently, the relay limits connection and request rates per address and slows down repeated failed handshakes.",
             cmd="allow:\n  - RFWV-MMGL-GOJG-T6GD-PBHU    # nas\n  - Z4JX-HZ3Q-UXGU-WWJN-VGWB    # backup\n  - NWO3-CUBA-ELAB-CSPZ-U4AA    # alice-laptop\n  - TO2K-QRAQ-O2WZ-57QK-BZLF    # bob-pc")
    s += uc(13, "No single point of failure: a backup relay",
             "The relay must not become the one machine whose failure stops everybody.",
             ["Copy `server.crt` and `server.key` from the main relay's `/etc/storage-tunnel/` to the backup machine <b>before</b> running `server init` there, and add `standby: true` to its `server.yaml`.",
              "On every storage and PC, add the backup under `server.backups` (or <i>Backup servers</i> in the settings window)."],
             "When the main relay cannot be reached, all machines move to the backup within seconds and drives stay mounted. They check the main relay every minute and return to it as soon as it answers, so everyone ends up on the same relay again.",
             cmd='server:\n  address: 203.0.113.10:7443\n  backups: ["203.0.113.20:7443"]')
    s += uc(14, "Be told when something breaks",
             "The administrator wants a message in the team chat when a storage goes offline, a disk fills up or a replica stops receiving copies.",
             ["Add an `alerts` section to the relay's `server.yaml`: a web address that accepts a JSON message (most chat and notification services do), or a command to run.",
              "Run `server test-alert` to check the delivery."],
             "An alert is sent when a problem has lasted `delay`, repeated every `repeat` while it lasts, and once more when it is resolved. Monitoring systems can also read live figures from `http://127.0.0.1:7480/metrics` on the relay.",
             cmd='alerts:\n  webhook: https://chat.example.com/hooks/storage   # receives {"text": "..."}\n  delay: 1m\n  repeat: 6h\n  ignore: ["client/offline"]                       # laptops go offline every evening')
    s += uc(15, "A disk that is mounted late after a reboot",
             "The shared folder lives on a separate data disk. After a reboot, the disk is sometimes mounted a few minutes after the storage service starts.",
             ["Nothing to set up: when a folder is shared, the storage notes the disk it lives on and only serves the folder from that disk."],
             "Until the disk is there, the folder waits instead of writing to the system disk; `server status` shows “waiting for disk”. As soon as the disk is mounted, the storage switches to it within two seconds. Use `-any-disk` when sharing if a folder may legitimately move between disks.")
    s += uc(16, "Roll out a new version to every machine",
             "A new release is out and all storages and PCs should run it, without visiting each machine.",
             ["Copy the signed release folder (programs plus `manifest.json` and `manifest.sig`) to the relay and run `server publish <folder>`. The relay checks the signature and every checksum before offering it.",
              "On each machine, choose how updates arrive with the `updates` setting: `notify` (default, only logs it), `auto` (installs and restarts by itself, checked every 6 hours) or `off`. `client update` / `storage update` installs at once."],
             "Machines install only releases signed by Data in Peta whose checksums match. Publish on the backup relay too, if you have one.")
    s += uc(17, "Run everything unattended",
             "The setup must keep working after power cuts, reboots and internet outages, with nobody logged in.",
             ["Run `install` for each program. On Linux this creates a system service that restarts automatically; on Windows a service that starts at boot."],
             "Storages share their folders and PCs mount their drives at boot, before anybody logs in, and every connection comes back by itself. On Windows the drive appears in every user's Explorer.")

    s += H2("6.18  All use cases at a glance")
    s += table(["#", "Need", "How"], [
        ["1", "Data centre or office storage, no VPN, no inbound ports", "One relay; storages and PCs connect out to it"],
        ["2", "One folder, many PCs, each sees a drive", "`storage share <folder> -client ID1 -client ID2 …`"],
        ["3", "Some PCs may only read", "`-read-only` per PC, or `read_only: true` for the folder"],
        ["4", "Several folders from one machine", "`storage share` once per folder; each is its own drive"],
        ["5", "Folders from several storages on one PC", "Each storage grants the PC; it mounts all of them"],
        ["6", "A different drive name on each PC", "`-client \"ID=Drive Name\"`"],
        ["7", "A copy of everything written, on another machine", "`storage replicate` with the folder's Folder-Replica-ID"],
        ["8", "Copies on several machines", "Same Folder-Replica-ID on each replica"],
        ["9", "Limit which machines may hold copies", "`replica_allow` on the original folder"],
        ["10", "Show a smaller size than the disk", "`quota_bytes` on the share"],
        ["11", "Trusted network, maximum speed", "`storage encrypt off`; direct office connections are automatic"],
        ["12", "Scripts and bulk transfers", "`client put / get / ls / mkdir / rm`"],
        ["13", "Upload while the storage is down", "`client put` queues; `client sync` delivers now"],
        ["14", "Measure the link", "`client bench -size 64 -files 4`"],
        ["15", "Only known machines may connect", "`allow` list in `server.yaml`"],
        ["16", "Disk mounted late or remounted", "Disk guard waits for it, then follows it"],
        ["17", "Keep running unattended", "`install` on every machine"],
        ["18", "Manage without the command line", "Settings window (`gui`, or double-click on Windows)"],
        ["19", "PC and storage in the same office", "Direct connection, automatic; relay as fallback"],
        ["20", "Slow or metered line", "Compression `auto` (default) or `on`"],
        ["21", "Large transfers over unreliable links", "Resume automatically"],
        ["22", "Relay must not be a single point of failure", "Backup relay under `server.backups`"],
        ["23", "Alerts when something breaks", "`alerts` in `server.yaml`"],
        ["24", "Roll out a new version", "`server publish`; `updates: auto` on the machines"],
        ["25", "Shared disk missing after reboot", "Folder waits for its disk instead of filling the system disk"],
    ], [0.05, 0.47, 0.48])

    # ------------------------------------------------------ 7 everyday operation
    s += H1("7  Everyday operation")
    s += H2("7.1  Checking health on the relay")
    s += [P(C("`server status` (on the relay) shows every connected storage and PC with its health, encryption and settings, every shared folder with its owner and replicas, and any problems."))]
    s += block("""
$ server status
Server version 1.0.1, 2 storage(s), 2 client session(s)

STORAGE  ID                        HEALTH   ENCRYPT  FOLDERS               REPLICA OF  UPTIME
backup   Z4JX-HZ3Q-UXGU-WWJN-VGWB  healthy  on       -                     projects    21s
nas      RFWV-MMGL-GOJG-T6GD-PBHU  healthy  on       projects(2 clients)   -           20s
                                                     archive(0 clients)
CLIENT        ID                        HEALTH   UPTIME  SETTINGS
alice-laptop  NWO3-CUBA-ELAB-CSPZ-U4AA  healthy  20s     workers=8 mounts=1 os=linux
bob-pc        TO2K-QRAQ-O2WZ-57QK-BZLF  healthy  20s     workers=8 mounts=2 os=windows

FOLDER    OWNER                     OWNER STATUS  REPLICAS
archive   RFWV-MMGL-GOJG-T6GD-PBHU  online        -
projects  RFWV-MMGL-GOJG-T6GD-PBHU  online        backup(healthy)

PROBLEMS: none
""")
    s += [P(C("The number after each folder counts the PCs with <b>write</b> access; read-only PCs are not counted. Machines that have been gone for more than two minutes are listed under OFFLINE (and forgotten after seven days). `server status -json` gives the same information for scripts."))]
    s += H2("7.2  Common tasks")
    s += table(["Task", "Command"], [
        ["Health of every machine", "`server status` (on the relay)"],
        ["What this PC can reach", "`client storages`, `client df`"],
        ["Folders, PCs and Folder-Replica-IDs of a storage", "`storage list`"],
        ["This machine's ID", "`client id` / `storage id`"],
        ["Grant a PC", "`storage share <folder> -client <ID>[=<drive name>]`"],
        ["Revoke a PC", "`storage unshare <share> -client <ID>`"],
        ["Stop sharing a folder", "`storage unshare <share>`"],
        ["Encryption on or off", "`storage encrypt on|off`"],
        ["Compare and repair replicas", "`client verify-replicas [path] -fix`"],
        ["Service state (Linux)", "`systemctl status storage-tunnel-<role>`; live log: `journalctl -u storage-tunnel-<role> -f`"],
        ["Service state (Windows)", "`sc query storage-tunnel-<role>`, or the settings window"],
        ["Check a settings file", "`<program> validate`"],
        ["Remove the service (settings and keys are kept)", "`<program> uninstall`"],
    ], [0.42, 0.58])
    s += H2("7.3  What happens when something is offline")
    s += table(["Situation", "Drives on the PCs", "Command-line transfers"], [
        ["Everything online", "Read and write", "Work"],
        ["Main storage offline", "Stay mounted, but look empty; opening files fails (“network location cannot be reached” on Windows, “Host is down” on Linux)", "`ls`, `get` fail; `put`, `mkdir`, `rm` are queued"],
        ["Main storage back", "Work again without remounting", "Queue delivered automatically"],
        ["Replica offline", "Unaffected; missed copies are caught up later", "Unaffected"],
        ["Relay restarted", "Reconnect within seconds; drives stay", "Work"],
        ["Main relay down, backup configured", "Move to the backup within seconds; drives stay", "Work"],
        ["Storage or PC rebooted", "Service starts at boot; drives come back", "Work"],
        ["Shared folder's disk not mounted", "Folder waits for its disk", "Work once the disk is mounted"],
    ], [0.26, 0.44, 0.30])

    # -------------------------------------------------------------- 8 settings
    s += H1("8  Settings reference")
    s += [P(C("Settings files are plain text (YAML) and are created with sensible defaults. The settings window edits the same files. Example files with explanations are in the `configs` folder of the archives. A running storage or client applies saved changes by itself."))]
    s += table(["File", "Setting", "Default", "Meaning"], [
        ["server.yaml", "`listen`", "`:7443`", "Public port of the relay"],
        ["server.yaml", "`allow`", "empty (any)", "IDs allowed to connect"],
        ["server.yaml", "`admin_listen`", "`127.0.0.1:7480`", "Local address for `server status` and metrics"],
        ["server.yaml", "`alerts`", "off", "Alert delivery (use case 6.14)"],
        ["server.yaml", "`updates_dir`", "`/var/lib/storage-tunnel/updates`", "Release offered to the machines"],
        ["server.yaml", "`standby`", "`false`", "`true` on a backup relay"],
        ["storage.yaml", "`name`", "computer name", "Name shown on PCs and in `server status`"],
        ["storage.yaml", "`encrypt`", "`false`", "End-to-end encryption to the PCs"],
        ["storage.yaml", "`compression`", "`on`", "`off` refuses compression for every PC"],
        ["storage.yaml", "`direct.listen`", "`:7444`", "Port for direct office connections; `off` = relay only"],
        ["storage.yaml", "`shares[].read_only`, `clients[].read_only`", "`false`", "Read-only for everyone, or per PC"],
        ["storage.yaml", "`shares[].quota_bytes`", "`0` (real disk)", "Size reported to PCs"],
        ["storage.yaml", "`shares[].replica_allow`", "empty", "Storage IDs allowed to keep copies"],
        ["storage.yaml", "`shares[].filesystem`", "disk at share time", "Disk the folder is served from (empty = any)"],
        ["client.yaml", "`storages[].mounts[].target`", "first letter from R: / `~/StorageTunnel/<name>`", "Where the drive appears"],
        ["client.yaml", "`storages[].mounts[].disabled`", "`false`", "Keep a folder known but do not mount it"],
        ["client.yaml", "`auto_accept`", "`true`", "Add newly granted folders automatically"],
        ["client.yaml", "`transfer.workers`", "`8`", "Parallel transfers per storage (1–64)"],
        ["client.yaml", "`transfer.compression`", "`auto`", "`auto` (relay only), `on`, `off`"],
        ["client.yaml", "`direct`", "`on`", "Connect straight to storages on the same network"],
        ["client.yaml", "`replica_check_interval`", "`10s`", "How often replica health is refreshed"],
        ["all", "`server.address`, `server.backups`", "–", "Relay and backup relays"],
        ["storage, client", "`updates`", "`notify`", "`notify`, `auto` or `off`"],
        ["all", "`log.level`, `log.file_level`, `log.keep_days`", "`info`, `warn`, `30`", "Logging"],
    ], [0.14, 0.32, 0.22, 0.32])

    # ---------------------------------------------------------------- 9 security
    s += H1("9  Security and updates")
    s += H2("9.1  How your data is protected")
    s += B([
        "<b>Identity:</b> every machine has its own key pair, and its ID is derived from the public key. A machine cannot pretend to have another machine's ID.",
        "<b>Access control:</b> the storage alone decides which IDs see which folders, and with which access. The relay cannot grant access.",
        "<b>Transport:</b> every connection to the relay uses TLS, and the relay's certificate is pinned at the first connection.",
        "<b>End-to-end encryption</b> (`storage encrypt on`): a second TLS 1.3 layer runs between storage and PC, so the relay only passes encrypted bytes. Copies of an encrypted folder are never sent to a replica without encryption – switch it on on the replica too.",
        "<b>Folder isolation:</b> every path is resolved inside the shared folder; `..`, absolute paths and links cannot reach anything outside it.",
        "<b>Folder-Replica-IDs</b> are secrets. The relay only receives a proof derived from them, and wrong claims get no answer at all, so guessing gives no feedback.",
        "<b>Abuse limits</b> on the relay: connection and request rates per address, penalties for failed handshakes, an optional `allow` list.",
        "<b>Settings window:</b> reachable only from the same computer, with a one-time token per window; changes need administrator rights.",
    ])
    s += H2("9.2  Encryption combinations with a replica")
    s += table(["Main storage", "Replica", "Result"], [
        ["on", "on", "Encrypted end to end on both links; data identical on both – <b>recommended</b>"],
        ["on", "off", "Main storage works; <b>no copies</b> are sent to the replica until `storage encrypt on` is run there (the PC logs a warning)"],
        ["off", "on", "Works; only the replica link is end-to-end encrypted"],
        ["off", "off", "Works; fastest; the relay could read the data – only for trusted networks"],
    ], [0.15, 0.15, 0.70])
    s += H2("9.3  Signed updates")
    s += [P(C("Every release is signed by Data in Peta. Before a program replaces itself it checks the release's signature and the checksum of the new file; anything that does not match is refused. Updates are offered through the relay (use case 6.16). Version 1.0.1 introduced a new signing key: machines that run 1.0.0 must be updated to 1.0.1 once by hand; later updates then work automatically."))]

    # ---------------------------------------------------------- 10 troubleshooting
    s += H1("10  Troubleshooting")
    s += table(["Symptom", "Likely cause", "What to do"], [
        ["`client init` or `share` says it cannot reach the server", "TCP 7443 blocked, or wrong address", "Check the address; open TCP 7443 inbound on the relay and outbound on the machine; test with the settings window's <i>Check now</i>."],
        ["No drive appears on a PC", "The PC is not granted, or the service is not running", "`client storages` on the PC; `storage list` on the storage (is the PC's ID listed?); `client install`."],
        ["No drive on a new Windows or Linux PC", "Drive support not installed", "Run `install-deps.cmd` (Windows, as Administrator) or `sudo ./install-deps.sh` (Linux) once."],
        ["Drive is there but empty, files cannot be opened", "The main storage is offline", "`server status` on the relay; start or reconnect the storage. The drive works again by itself."],
        ["“Read-only file system” or a permission error when saving", "The PC has read-only access", "Ask the storage administrator to change the access (<i>Edit</i> in the storage window)."],
        ["`server status`: folder “waiting for disk”", "The disk the folder lives on is not mounted", "Mount the disk; the storage switches to it within two seconds."],
        ["Replica receives no copies", "Main storage encrypts, replica does not", "`storage encrypt on` on the replica."],
        ["Replica is missing files", "It was offline, or files were renamed", "`client verify-replicas /path -fix` on a PC with write access."],
        ["Two files overwrite each other between Windows and Linux", "Names that differ only in upper/lower case", "Avoid such names: Windows treats them as the same file, Linux storages do not."],
        ["Settings window: “link has expired”", "The window's one-time token was used or the window was closed", "Open the settings again (`gui`)."],
        ["Changes in the settings window are not saved", "Not started with administrator rights", "Start it as Administrator (Windows) or with `sudo` (Linux)."],
    ], [0.3, 0.27, 0.43])
    s += [P(C("Warnings and errors are also written to daily log files (chapter 3.4). On Linux, `journalctl -u storage-tunnel-<role> -f` shows the live log of a service."))]
    s += H2("10.1  Known limitations")
    s += B([
        "Deletions are not copied to replicas, and a renamed file keeps its old name on the replica as well.",
        "While the main storage is offline, writing through a drive fails; only the command-line `put`, `mkdir` and `rm` are queued.",
        "PCs cache very little: every read goes to the storage, so speed follows the network links.",
        "With a backup relay, a storage and a PC that can each reach only a different relay cannot see each other until both reach the same one.",
        "If a shared folder was created on the system disk because its real disk was not mounted yet, files written in the meantime stay there, hidden once the real disk is mounted.",
    ])

    # ------------------------------------------------------------------ 11 license
    s += H1("11  License and support")
    s += [P(C(f"{PRODUCT} is developed by <b>{ORG}</b>. Author: {AUTHOR}."))]
    s += [P(C(f"The software and its source code are licensed under the <b>Apache License, Version 2.0</b>. You may download, use, change and share the source code and the programs. Anyone who shares the software, or a work built from it, as source or as programs, must keep the <b>NOTICE</b> file and give credit to <b>“{ORG}”</b> (Apache License 2.0, section 4(d)). The full license text is in the `LICENSE` file of every download."))]
    s += block(f"""
{PRODUCT.lower().replace(' ', '-')}
Copyright {date.today().year} {ORG}
Author: {AUTHOR}

This product includes software developed by {ORG}.
""")
    s += [P(C("Releases, source code and issue reports: `github.com/Data-in-Peta/tunnel-storage`. When reporting a problem, include the output of `<program> version`, `server status` (from the relay) and the relevant lines of the log files."))]
    return s


def main():
    out = sys.argv[1] if len(sys.argv) > 1 else os.path.join(ROOT, "docs", "tunnel-storage-user-manual.pdf")
    doc = Manual(out)
    doc.multiBuild(content())
    print(out)


if __name__ == "__main__":
    main()
