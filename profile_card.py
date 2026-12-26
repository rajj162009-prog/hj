"""Premium wide profile card (1280x640) for the /profile command.

Layout = Dark App sample (templates/wide-1-dark.png): badi gol profile
photo baayein, naam + @username + MEMBER pill, daayein USDT balance
hero me, neeche stats ki kataar aur highest transaction line.

Sirf Pillow chahiye. Font Render par pakka mile waisa rakha hai:
pehle aam system fonts (DejaVu/Liberation/Noto), na mile to Pillow ka
built-in scalable font — card har haal me banta hai.
"""
from __future__ import annotations

import io
import os
from typing import Optional

from PIL import Image, ImageDraw, ImageFont, ImageOps

CARD_W, CARD_H = 1280, 640

_BG = (5, 5, 6)
_PANEL = (16, 16, 20)
_PANEL_BORDER = (38, 38, 44)
_BOX = (24, 24, 30)
_BOX_BORDER = (44, 44, 52)
_WHITE = (245, 245, 247)
_GREY = (150, 150, 158)
_FAINT = (120, 120, 128)
_GOLD = (212, 175, 55)
_GOLD_SOFT = (232, 197, 92)
_PILL_BG = (58, 50, 22)
_AVATAR_BG = (43, 38, 24)

_FONT_CANDIDATES = {
    True: [  # bold
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
        "/usr/share/fonts/truetype/noto/NotoSans-Bold.ttf",
    ],
    False: [  # regular
        "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
        "/usr/share/fonts/truetype/noto/NotoSans-Regular.ttf",
    ],
}
_font_path_cache: dict[bool, Optional[str]] = {}
_font_cache: dict[tuple[int, bool], ImageFont.FreeTypeFont] = {}


def _font(size: int, bold: bool = False) -> ImageFont.FreeTypeFont:
    # Font object cache: har card par wahi size baar-baar bante the,
    # file se load hone me samay lagta tha.
    key = (size, bold)
    if key in _font_cache:
        return _font_cache[key]
    if bold not in _font_path_cache:
        _font_path_cache[bold] = next(
            (p for p in _FONT_CANDIDATES[bold] if os.path.exists(p)), None)
    path = _font_path_cache[bold]
    if path:
        font = ImageFont.truetype(path, size)
    else:
        # Pillow >= 10.1 ka built-in scalable font — Render ke slim
        # image par system font na mile tab bhi card saaf banta hai.
        try:
            font = ImageFont.load_default(size=size)
        except TypeError:  # bahut purana Pillow
            font = ImageFont.load_default()
    _font_cache[key] = font
    return font


def _text_w(draw: ImageDraw.ImageDraw, text: str, font) -> float:
    return draw.textlength(text, font=font)


def _fit_font(draw, text: str, size: int, max_w: float,
              bold: bool = False):
    """Text max_w me aa jaye itna font chhota karo (kata kabhi nahi)."""
    while size > 18:
        font = _font(size, bold)
        if _text_w(draw, text, font) <= max_w:
            return font
        size -= 4
    return _font(size, bold)


def _spaced(draw, xy, text: str, font, fill, spacing: int = 4,
            anchor_right: Optional[int] = None) -> None:
    """Letter-spacing wala chhota label (USDT BALANCE type)."""
    widths = [_text_w(draw, ch, font) for ch in text]
    total = sum(widths) + spacing * max(0, len(text) - 1)
    x = (anchor_right - total) if anchor_right is not None else xy[0]
    y = xy[1]
    for ch, w in zip(text, widths):
        draw.text((x, y), ch, font=font, fill=fill)
        x += w + spacing


def _spaced_w(draw, text: str, font, spacing: int = 4) -> float:
    return sum(_text_w(draw, ch, font) for ch in text) \
        + spacing * max(0, len(text) - 1)


def _avatar(pfp_bytes: Optional[bytes], initial: str,
            size: int = 208) -> Image.Image:
    """Asli pfp gol ghare me; na mile to naam ke akshar wala avatar."""
    if pfp_bytes:
        try:
            img = Image.open(io.BytesIO(pfp_bytes)).convert("RGB")
            img = ImageOps.fit(img, (size, size), Image.LANCZOS)
        except Exception:
            img = None
    else:
        img = None
    if img is None:
        img = Image.new("RGB", (size, size), _AVATAR_BG)
        d = ImageDraw.Draw(img)
        letter = (initial or "?").strip()[:1].upper() or "?"
        font = _font(96, bold=True)
        d.text((size / 2, size / 2), letter, font=font,
               fill=_GOLD_SOFT, anchor="mm")
    out = Image.new("RGBA", (size, size), (0, 0, 0, 0))
    out.paste(img, (0, 0), _avatar_mask(size))
    return out


_mask_cache: dict[int, Image.Image] = {}


def _avatar_mask(size: int) -> Image.Image:
    if size not in _mask_cache:
        mask = Image.new("L", (size, size), 0)
        ImageDraw.Draw(mask).ellipse((0, 0, size, size), fill=255)
        _mask_cache[size] = mask
    return _mask_cache[size]


_base_cache: Optional[Image.Image] = None


def _base_image() -> Image.Image:
    """Card ka woh hissa jo har baar ek jaisa banta hai — panel,
    divider, stats ke khane aur sthir label — ek baar bana ke rakho,
    har card par sirf copy lo. Design bilkul wahi hai."""
    global _base_cache
    if _base_cache is not None:
        return _base_cache.copy()
    img = Image.new("RGB", (CARD_W, CARD_H), _BG)
    d = ImageDraw.Draw(img, "RGBA")
    d.rounded_rectangle((36, 36, CARD_W - 36, CARD_H - 36), radius=30,
                        fill=_PANEL, outline=_PANEL_BORDER, width=2)
    right = CARD_W - 84
    _spaced(d, (0, 92), "USDT BALANCE", _font(23), _FAINT, spacing=5,
            anchor_right=right)
    d.line((84, 336, CARD_W - 84, 336), fill=_PANEL_BORDER, width=2)
    box_y, box_h, gap = 366, 106, 24
    box_w = (CARD_W - 84 * 2 - gap * 2) // 3
    for i, label in enumerate((None, "TRANSACTIONS", "HIGHEST")):
        x = 84 + i * (box_w + gap)
        d.rounded_rectangle((x, box_y, x + box_w, box_y + box_h),
                            radius=20, fill=_BOX, outline=_BOX_BORDER,
                            width=2)
        if label:
            l_font = _font(19)
            lw = _spaced_w(d, label, l_font, spacing=3)
            _spaced(d, (x + (box_w - lw) / 2, box_y + 68), label,
                    l_font, _FAINT, spacing=3)
    brand_font = _font(27, bold=True)
    d.text((right - _text_w(d, "BIEXC", brand_font), 524), "BIEXC",
           font=brand_font, fill=_GOLD)
    _base_cache = img
    return img.copy()


def render_profile_card(*, name: str, username: Optional[str],
                        pfp_bytes: Optional[bytes],
                        usdt_balance: str, bnb_balance: str,
                        usdc_balance: str, total_volume: str,
                        volume_label: str, tx_count: int,
                        highest_amount: str,
                        highest_line: str) -> bytes:
    """1280x640 PNG card ke bytes. Saari values pehle se formatted
    strings hain (amount 2 decimal wala format bot deta hai).
    Sthir hissa (panel/khane/label) cache se aata hai."""
    img = _base_image()
    d = ImageDraw.Draw(img, "RGBA")

    # --- profile photo + naam (baayein) ---
    avatar = _avatar(pfp_bytes, name)
    ax, ay, asz = 78, 78, 208
    img.paste(avatar, (ax, ay), avatar)
    d.ellipse((ax, ay, ax + asz, ay + asz), outline=_GOLD, width=4)

    name_x = 325
    name_font = _fit_font(d, name, 56, 430, bold=True)
    d.text((name_x, 112), name, font=name_font, fill=_WHITE)
    if username:
        d.text((name_x, 182), f"@{username}", font=_font(32), fill=_GREY)
        pill_y = 232
    else:
        pill_y = 196
    pill_text = "MEMBER"
    pill_font = _font(21, bold=True)
    pill_w = _spaced_w(d, pill_text, pill_font, spacing=3) + 36
    d.rounded_rectangle((name_x, pill_y, name_x + pill_w, pill_y + 40),
                        radius=20, fill=_PILL_BG)
    _spaced(d, (name_x + 18, pill_y + 8), pill_text, pill_font,
            _GOLD_SOFT, spacing=3)

    # --- balance hero (daayein; "USDT BALANCE" label base me hai) ---
    right = CARD_W - 84
    hero_font = _fit_font(d, usdt_balance, 94, 470, bold=True)
    hero_w = _text_w(d, usdt_balance, hero_font)
    d.text((right - hero_w, 126), usdt_balance, font=hero_font, fill=_WHITE)
    sub = f"BNB {bnb_balance}   ·   USDC {usdc_balance}"
    sub_font = _fit_font(d, sub, 31, 470)
    d.text((right - _text_w(d, sub, sub_font), 238), sub,
           font=sub_font, fill=_GREY)

    # --- stats kataar (khane + sthir label base me hain) ---
    stats = [(total_volume, volume_label),
             (f"{tx_count:,}", None),
             (highest_amount, None)]
    box_y, gap = 366, 24
    box_w = (CARD_W - 84 * 2 - gap * 2) // 3
    for i, (value, label) in enumerate(stats):
        x = 84 + i * (box_w + gap)
        v_font = _fit_font(d, value, 44, box_w - 36, bold=True)
        d.text((x + box_w / 2, box_y + 38), value, font=v_font,
               fill=_WHITE, anchor="mm")
        if label:
            l_font = _font(19)
            lw = _spaced_w(d, label, l_font, spacing=3)
            _spaced(d, (x + (box_w - lw) / 2, box_y + 68), label,
                    l_font, _FAINT, spacing=3)

    # --- neeche highest line (BIEXC base me hai) ---
    line_font = _fit_font(d, highest_line, 29, 880)
    d.text((84, 522), highest_line, font=line_font, fill=_GREY)

    buf = io.BytesIO()
    # optimize=True PNG save ko sabse slow karta tha (~100 ms);
    # compress_level=1 dikhne me bilkul waisa, file thodi badi
    # lekin Telegram ke liye na ke barabar.
    img.save(buf, format="PNG", compress_level=1)
    return buf.getvalue()
