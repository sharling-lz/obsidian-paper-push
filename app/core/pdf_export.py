"""中文 A4 PDF 渲染（版式参考 leebron801088/arxiv-daily-paper-digest，MIT License，支持动态主题与跨页续排）。"""
from __future__ import annotations

from datetime import datetime
from html import escape
from pathlib import Path
from tempfile import NamedTemporaryFile
from zoneinfo import ZoneInfo

from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.cidfonts import UnicodeCIDFont
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.pdfgen.canvas import Canvas
from reportlab.platypus import Paragraph

TZ = ZoneInfo("Asia/Shanghai")
W, H = A4
MARGIN = 50
WIDTH = W - 2 * MARGIN
LABEL = 100
FLOOR = 48
CARD_GAP = 12

TEXT = colors.HexColor("#26353A")
MUTED = colors.HexColor("#596C72")
TEAL = colors.HexColor("#007C8C")
STRIPE = colors.HexColor("#13AEBE")
BAND = colors.HexColor("#EFF2F3")
PILL = colors.HexColor("#E6F6F7")
RULE = colors.HexColor("#CEDADC")

SECTIONS = [
    ("problem", "研究动机"), ("method", "核心方法与创新"),
    ("results", "实验结果"), ("questions", "可能存在的问题或不足"),
]


def register_styles(font_path: str = ""):
    font = None
    if font_path and Path(font_path).exists():
        font = Path(font_path)
    elif Path("/System/Library/Fonts/Supplemental/Songti.ttc").exists():
        font = Path("/System/Library/Fonts/Supplemental/Songti.ttc")
    if font:
        try:
            if str(font).endswith(".ttc"):
                if "Songti" in str(font):
                    pdfmetrics.registerFont(TTFont("DigestBody", str(font), subfontIndex=6))
                    pdfmetrics.registerFont(TTFont("DigestBold", str(font), subfontIndex=1))
                else:
                    pdfmetrics.registerFont(TTFont("DigestBody", str(font), subfontIndex=0))
                    pdfmetrics.registerFont(TTFont("DigestBold", str(font), subfontIndex=0))
            else:
                pdfmetrics.registerFont(TTFont("DigestBody", str(font)))
                pdfmetrics.registerFont(TTFont("DigestBold", str(font)))
            body, bold = "DigestBody", "DigestBold"
        except Exception:
            pdfmetrics.registerFont(UnicodeCIDFont("STSong-Light"))
            body = bold = "STSong-Light"
    else:
        pdfmetrics.registerFont(UnicodeCIDFont("STSong-Light"))
        body = bold = "STSong-Light"
    return {
        "headline": ParagraphStyle("headline", fontName=bold, fontSize=21, leading=27, alignment=TA_CENTER, textColor=TEXT, wordWrap="CJK"),
        "subtitle": ParagraphStyle("subtitle", fontName=body, fontSize=8.6, leading=12, alignment=TA_CENTER, textColor=MUTED, wordWrap="CJK"),
        "band": ParagraphStyle("band", fontName=bold, fontSize=12.4, leading=17, textColor=TEXT, wordWrap="CJK"),
        "tag": ParagraphStyle("tag", fontName=bold, fontSize=8.5, leading=11, textColor=TEAL, wordWrap="CJK"),
        "title": ParagraphStyle("title", fontName="Helvetica-Bold", fontSize=10.4, leading=13, textColor=TEXT),
        "field": ParagraphStyle("field", fontName=bold, fontSize=8.4, leading=10.8, textColor=MUTED, wordWrap="CJK"),
        "body": ParagraphStyle("body", fontName=body, fontSize=9.1, leading=12, textColor=TEXT, wordWrap="CJK"),
        "note": ParagraphStyle("note", fontName=body, fontSize=8.8, leading=12.5, textColor=MUTED, wordWrap="CJK"),
        "meta": ParagraphStyle("meta", fontName=body, fontSize=8.5, leading=11, textColor=MUTED, wordWrap="CJK"),
    }


def paragraph(value: str, style, width: float, markup: bool = False):
    p = Paragraph(value if markup else escape(str(value or "")), style)
    return p, p.wrap(width, H)[1]


def escape_url(value: str) -> str:
    return escape(value or "", quote=True)


def draw(p, c: Canvas, x: float, y: float):
    p.drawOn(c, x, y - p.height)


def footer(c: Canvas, page: int, ctx: dict, styles) -> None:
    c.setStrokeColor(RULE)
    c.setLineWidth(.5)
    c.line(MARGIN, 43, W - MARGIN, 43)
    if ctx.get("window_label"):
        label = ctx["window_label"]
    else:
        try:
            first = datetime.fromisoformat(ctx["start"]).astimezone(TZ)
            last = datetime.fromisoformat(ctx["end"]).astimezone(TZ)
            label = f"检索范围（北京时间） {first:%Y-%m-%d %H:%M} 至 {last:%Y-%m-%d %H:%M}"
        except Exception:
            label = "前沿学术论文推送"
    text, height = paragraph(label, styles["note"], WIDTH - 30)
    draw(text, c, MARGIN, 35)
    c.setFillColor(MUTED)
    c.setFont("Helvetica", 9)
    c.drawRightString(W - MARGIN, 25, str(page))
    c.showPage()


def draw_header(c: Canvas, ctx: dict, index: int, title: str, note: str, complete: bool, count: int, styles, continued: bool) -> float:
    date_label = ctx.get("date_label") or ""
    text, height = paragraph(f"{date_label} 前沿学术论文推送", styles["headline"], WIDTH)
    draw(text, c, MARGIN, H - 32)
    sub = ctx.get("source_subtitle") or "LLM 筛选 · 跨期去重 · arXiv 或会议论文"
    subtitle, _ = paragraph(sub, styles["subtitle"], WIDTH)
    draw(subtitle, c, MARGIN, H - 66)
    y = H - 92
    topic_title = f"{index:02d}  {title}" + ("（续）" if continued else "")
    topic, ht = paragraph(topic_title, styles["band"], WIDTH - 32)
    box = max(38, ht + 16)
    c.setFillColor(BAND)
    c.roundRect(MARGIN, y - box, WIDTH, box, 5, stroke=0, fill=1)
    c.setFillColor(STRIPE)
    c.roundRect(MARGIN, y - box, 4, box, 2, stroke=0, fill=1)
    draw(topic, c, MARGIN + 14, y - (box - ht) / 2)
    y -= box + 10
    details = f"说明  本期收录 {count} 篇。{note}"
    if not complete:
        details += " 【注意】本主题检索覆盖可能不完整。"
    detail, _ = paragraph(details, styles["note"], WIDTH)
    draw(detail, c, MARGIN, y)
    return y - detail.height - 16


def card_parts(paper: dict, order: int, styles):
    tag, _ = paragraph(paper.get("tag") or "精选论文", styles["tag"], LABEL - 12)
    title, _ = paragraph(f"{order}. {paper.get('title', '')}", styles["title"], WIDTH - LABEL)
    try:
        dates = datetime.fromisoformat(paper["first_submission_date"]).astimezone(TZ)
        date_str = f"{dates:%Y-%m-%d %H:%M}"
    except Exception:
        date_str = paper.get("first_submission_date", "未知")
    base = paper["arxiv_base_id"]
    version = paper.get("latest_version") or "v1"
    if not str(version).startswith("v"):
        version = ""
    is_conf = paper.get("source_type") == "conference"
    if is_conf:
        abs_u = escape_url(paper.get("abstract_url") or "")
        pdf_u = escape_url(paper.get("pdf_url") or "")
        links = ""
        if pdf_u and pdf_u != abs_u:
            links += f'<link href="{pdf_u}" color="#007C8C">官方 / 可读论文 PDF</link>　|　'
        if abs_u:
            links += f'<link href="{abs_u}" color="#007C8C">官方论文页面</link>'
        if not links:
            links = "（无公开链接）"
        date_str = paper.get("venue_official", "")
        meta_extra = "  |  手动补入" if paper.get("manual") else ""
        fields = [
            ("作者", ", ".join(paper.get("authors") or []) or "作者未核实", "meta"),
            ("链接", links, "link"),
            ("会议 / 状态", paper.get("venue") or date_str, "meta"),
            ("发表信息", f"{date_str} 正式发表{meta_extra}" + (f"  |  同名 arXiv:{paper['arxiv_matched_id']}" if paper.get("arxiv_matched_id") else ""), "meta"),
        ]
    else:
        links = (
            f'<link href="https://arxiv.org/pdf/{base}{version}" color="#007C8C">arXiv 论文 PDF</link>'
            f'　|　<link href="https://arxiv.org/abs/{base}" color="#007C8C">arXiv 摘要页面</link>'
        )
        meta_extra = "  |  手动补入" if paper.get("manual") else ""
        fields = [
            ("作者", ", ".join(paper.get("authors") or []) or "作者未核实", "meta"),
            ("链接", links, "link"),
            ("会议 / 状态", paper.get("venue") or "预印本；录用未确认", "meta"),
            ("首发 / 版本", f"{date_str}（北京时间）  |  {version or '未知'}  |  arXiv:{base}{meta_extra}", "meta"),
        ]
    fields += [(label, paper.get(key, ""), "body") for key, label in SECTIONS]
    fields.append(("阅读依据", paper.get("evidence") or "摘要", "meta"))
    rows = []
    for label, value, role in fields:
        left, lh = paragraph(label, styles["field"], LABEL - 8)
        right, rh = paragraph(value, styles["meta" if role == "link" else role], WIDTH - LABEL, markup=role == "link")
        rows.append((left, right, max(lh, rh) + (1.6 if role == "body" else 1.1)))
    head_height = max(title.height, tag.height + 6) + 6
    return tag, title, rows, head_height


def render_pdf(ctx: dict, sections: list[dict], out_path: Path, font_path: str = "") -> int:
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    if out_path.exists():
        raise FileExistsError(f"PDF 文件已存在：{out_path}")
    styles = register_styles(font_path)
    with NamedTemporaryFile(dir=str(out_path.parent), prefix=".digest-", suffix=".pdf", delete=False) as stream:
        temp = Path(stream.name)
    page_no = 1
    try:
        c = Canvas(str(temp), pagesize=A4, pageCompression=1)
        c.setTitle(f"{ctx.get('date_label', '')} 前沿学术论文推送")
        c.setSubject("前沿学术论文推送 LLM Digest")
        for idx, section in enumerate(sections, start=1):
            key = f"topic_{idx}_{section['id']}"
            c.bookmarkPage(key)
            c.addOutlineEntry(section["title"], key, level=0, closed=False)
            y = draw_header(c, ctx, idx, section["title"], section.get("note", ""), section.get("complete", True), len(section["papers"]), styles, False)
            if not section["papers"]:
                msg = section.get("empty_reason") or "本主题没有更多符合要求的新论文（AI 已自动回溯检索并由模型判断相关性，宁缺毋滥）。"
                p, _ = paragraph(msg, styles["body"], WIDTH)
                draw(p, c, MARGIN, y)
                footer(c, page_no, ctx, styles)
                page_no += 1
                continue

            for order, paper in enumerate(section["papers"], start=1):
                tag, title, rows, head_height = card_parts(paper, order, styles)
                needed = head_height + rows[0][2] + 12
                if y - needed < FLOOR:
                    footer(c, page_no, ctx, styles)
                    page_no += 1
                    y = draw_header(c, ctx, idx, section["title"], section.get("note", ""), section.get("complete", True), len(section["papers"]), styles, True)

                c.setFillColor(PILL)
                c.roundRect(MARGIN, y - tag.height - 6, LABEL - 10, tag.height + 6, 4, stroke=0, fill=1)
                draw(tag, c, MARGIN + 6, y - 3)
                draw(title, c, MARGIN + LABEL, y)
                y -= head_height

                for left, right, height in rows:
                    if y - height < FLOOR:
                        footer(c, page_no, ctx, styles)
                        page_no += 1
                        y = draw_header(c, ctx, idx, section["title"], section.get("note", ""), section.get("complete", True), len(section["papers"]), styles, True)
                        cont, _ = paragraph(f"接上文  ·  {paper.get('title', '')}", styles["meta"], WIDTH - LABEL)
                        draw(cont, c, MARGIN + LABEL, y)
                        y -= cont.height + 8
                    draw(left, c, MARGIN + 2, y)
                    draw(right, c, MARGIN + LABEL, y)
                    y -= height

                c.setStrokeColor(RULE)
                c.setLineWidth(.65)
                c.line(MARGIN, y - 3, W - MARGIN, y - 3)
                y -= CARD_GAP
            footer(c, page_no, ctx, styles)
            page_no += 1
        c.save()
        temp.replace(out_path)
    finally:
        if temp.exists():
            temp.unlink()
    return page_no - 1
