"""
Pomocne funkcije za popunjavanje prezentacija: slajdovi su slike 1920x1080 (izvoz iz dizajn alata),
pa se rezultati upisuju direktno u sliku, istim fontom (Urbanist / Playfair Display) i bojama.

  erase(img, box)            - brise sadrzaj pravougaonika interpolacijom okolne pozadine
  text(img, xy, s, ...)      - upisuje tekst (anchor kao u PIL-u: "ls", "rs", "ms", ...)
  table_lines(img, box)      - pronalazi linije tabele (za tacne koordinate celija)
"""
import os

import numpy as np
from PIL import Image, ImageDraw, ImageFont

FONT_DIR = os.environ.get("SLIDE_FONTS", os.path.join(os.path.dirname(__file__), "fonts"))
INK = (26, 21, 48)          # tamni tekst na svetlim slajdovima
VIOLET = (110, 63, 222)     # akcentna ljubicasta (naslovi u kurzivu)
MUTED = (110, 106, 128)     # sitan sivi tekst (fusnote)
WHITE = (255, 255, 255)

_FONTS = {"sans": "Urbanist[wght].ttf", "serif-italic": "PlayfairDisplay-Italic[wght].ttf",
          "serif": "PlayfairDisplay[wght].ttf", "mono": "JetBrainsMono[wght].ttf"}


def font(kind="sans", size=30, weight=400):
    f = ImageFont.truetype(os.path.join(FONT_DIR, _FONTS[kind]), size)
    try:
        f.set_variation_by_axes([weight])
    except Exception:
        pass
    return f


def erase(img, box, axis="h"):
    """Brise box=(x0,y0,x1,y1). axis="h": svaki red se popunjava linearnim prelazom izmedju piksela
    levo i desno od boxa (glatki gradijenti); axis="v": svaka kolona izmedju piksela iznad i ispod
    (vertikalne pruge na naslovnim slajdovima)."""
    a = np.asarray(img).astype(float)
    x0, y0, x1, y1 = box
    if axis == "flat":                  # celije tabela: ravna pozadina = najcesca (medijana) boja celije
        a[y0:y1, x0:x1] = np.median(a[y0:y1, x0:x1].reshape(-1, 3), axis=0)
    elif axis == "below":               # kopija trake odmah ispod (talasi/pruge u pozadini ostaju), meki prelaz
        h = y1 - y0
        src = a[y1 + 4:y1 + 4 + h, x0:x1].copy()
        # korekcija boje po koloni: gornja i donja ivica se tacno poklapaju sa okolinom
        # (prosek 6 redova + izravnavanje po x, da tanke linije talasa ne postanu vertikalne pruge)
        k = np.ones(61) / 61
        smooth = lambda v: np.stack([np.convolve(np.pad(v[:, c], 30, mode="edge"), k, "valid")  # noqa: E731
                                     for c in range(3)], 1)
        top_off = smooth(a[y0 - 6:y0, x0:x1].mean(0) - src[:6].mean(0))
        bot_off = smooth(a[y1:y1 + 6, x0:x1].mean(0) - src[-6:].mean(0))
        t = np.linspace(0, 1, h)[:, None, None]
        src += top_off[None] * (1 - t) + bot_off[None] * t
        w = np.ones((h, x1 - x0, 1))
        f = min(12, (x1 - x0) // 4)
        ramp = np.linspace(0, 1, f)[None, :, None]
        w[:, :f] *= ramp
        w[:, -f:] *= ramp[:, ::-1]
        # ivice (bez teksta) se blago stapaju sa originalom, da se ne vidi sav
        a[y0:y1, x0:x1] = src * w + a[y0:y1, x0:x1] * (1 - w)
    elif axis == "h":
        left, right = a[y0:y1, x0 - 2], a[y0:y1, x1 + 1]
        t = np.linspace(0, 1, x1 - x0)[None, :, None]
        a[y0:y1, x0:x1] = left[:, None, :] * (1 - t) + right[:, None, :] * t
    else:
        top, bot = a[y0 - 2, x0:x1], a[y1 + 1, x0:x1]
        t = np.linspace(0, 1, y1 - y0)[:, None, None]
        a[y0:y1, x0:x1] = top[None, :, :] * (1 - t) + bot[None, :, :] * t
    img.paste(Image.fromarray(a.clip(0, 255).astype("uint8")))


def text(img, xy, s, kind="sans", size=30, weight=400, fill=INK, anchor="ls"):
    ImageDraw.Draw(img).text(xy, s, font=font(kind, size, weight), fill=fill, anchor=anchor)


def rich(img, xy, parts, size=30, anchor_right=False):
    """Niz delova [(tekst, kind, weight, boja)] u jednom redu - npr. obican tekst + kurziv u akcentu.
    xy je leva (ili desna, ako anchor_right) tacka bazne linije."""
    widths = [font(k, size, w).getlength(s) for s, k, w, _ in parts]
    x, y = xy
    if anchor_right:
        x -= sum(widths)
    for (s, k, w, c), wd in zip(parts, widths):
        text(img, (x, y), s, k, size, w, c, "ls")
        x += wd


def table_lines(img, box, thr=12):
    """Vraca (y-linije, x-linije) unutar boxa: redovi/kolone koji su primetno tamniji od pozadine."""
    g = np.asarray(img.convert("L")).astype(float)
    x0, y0, x1, y1 = box
    sub = g[y0:y1, x0:x1]
    bg = np.median(sub)
    ys = [y0 + i for i in range(sub.shape[0]) if (sub[i] < bg - thr).mean() > 0.6]
    xs = [x0 + j for j in range(sub.shape[1]) if (sub[:, j] < bg - thr).mean() > 0.6]
    ys = _merge(ys)
    # debela linija iznad zaglavlja + okvir tabele odmah ispod nje -> zadrzi samo okvir
    ys = [y for k, y in enumerate(ys) if not (k + 1 < len(ys) and ys[k + 1] - y < 16)]
    return ys, _merge(xs)


def _merge(v):
    out = []
    for p in v:
        if out and p - out[-1][-1] <= 2:
            out[-1].append(p)
        else:
            out.append([p])
    return [round(sum(g) / len(g)) for g in out]


def fill_cells(img, ys, xs, values, size=30, pad=14, weight=400, fill=INK, first_col_left=False):
    """values[(r, c)] = tekst; r, c su indeksi celija izmedju linija ys/xs. Celija se brise i tekst
    upisuje desno poravnat (brojevi) ili levo (prva kolona)."""
    for (r, c), s in values.items():
        top, bot, left, right = ys[r] + 3, ys[r + 1] - 2, xs[c] + 3, xs[c + 1] - 2
        erase(img, (left, top, right, bot), axis="flat")
        base = (top + bot) // 2 + int(size * 0.36)
        if c == 0 and first_col_left:
            text(img, (left + pad - 3, base), s, size=size, weight=weight, fill=fill, anchor="ls")
        else:
            text(img, (right - pad + 2, base), s, size=size, weight=weight, fill=fill, anchor="rs")


def fit_image(path, box, bg=(255, 255, 255)):
    """Ucitava grafik i smanjuje ga da stane u box (cuva odnos stranica); vraca (slika, (x, y))."""
    im = Image.open(path).convert("RGB")
    x0, y0, x1, y1 = box
    s = min((x1 - x0) / im.width, (y1 - y0) / im.height)
    im = im.resize((int(im.width * s), int(im.height * s)), Image.LANCZOS)
    return im, (x0 + (x1 - x0 - im.width) // 2, y0 + (y1 - y0 - im.height) // 2)


def paste_card(img, path, box, radius=18, shadow=True):
    """Grafik kao 'kartica' sa zaobljenim uglovima i blagom senkom, u stilu prezentacije."""
    from PIL import ImageFilter
    im, (x, y) = fit_image(path, box)
    if shadow:
        sh = Image.new("RGBA", img.size, (0, 0, 0, 0))
        ImageDraw.Draw(sh).rounded_rectangle([x + 6, y + 10, x + im.width + 6, y + im.height + 10],
                                             radius, fill=(60, 30, 120, 50))
        sh = sh.filter(ImageFilter.GaussianBlur(14))
        base = img.convert("RGBA")
        base.alpha_composite(sh)
        img.paste(base.convert("RGB"))
    mask = Image.new("L", im.size, 0)
    ImageDraw.Draw(mask).rounded_rectangle([0, 0, im.width - 1, im.height - 1], radius, fill=255)
    img.paste(im, (x, y), mask)


PALETTE = ["#3B2A8C", "#6E3FDE", "#A879F2", "#D58BE8", "#F2B8E6", "#8C8C9E"]


def bar_chart(path, categories, series, ylabel="", ref=None, size=(16.6, 3.7), value_fmt=None,
              horizontal=False):
    """Grupisani stubici u stilu prezentacije (Urbanist, ljubicasta paleta, providna pozadina).
    series = {naziv: [vrednost po kategoriji]}; ref = horizontalna referentna linija (npr. 1.0)."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib import font_manager
    fp = os.path.join(FONT_DIR, _FONTS["sans"])
    font_manager.fontManager.addfont(fp)
    name = font_manager.FontProperties(fname=fp).get_name()
    plt.rcParams.update({"font.family": name, "font.size": 15, "axes.edgecolor": "#C9C4D8",
                         "axes.labelcolor": "#4A4560", "xtick.color": "#4A4560", "ytick.color": "#4A4560"})
    fig, ax = plt.subplots(figsize=size, dpi=100)
    n, k = len(categories), len(series)
    w = 0.8 / k
    for i, (lab, vals) in enumerate(series.items()):
        xs = [j + (i - (k - 1) / 2) * w for j in range(n)]
        bars = ax.bar(xs, vals, w * 0.92, label=lab, color=PALETTE[i % len(PALETTE)])
        if value_fmt:
            for b, v in zip(bars, vals):
                ax.text(b.get_x() + b.get_width() / 2, b.get_height(), value_fmt(v), ha="center",
                        va="bottom", fontsize=12, color="#4A4560")
    if ref is not None:
        ax.axhline(ref, color="#8C8C9E", lw=1.2, ls="--")
    ax.set_xticks(range(n))
    ax.set_xticklabels(categories)
    ax.set_ylabel(ylabel)
    for sp in ("top", "right"):
        ax.spines[sp].set_visible(False)
    ax.grid(axis="y", color="#E6E1F2", lw=0.8)
    ax.set_axisbelow(True)
    ax.legend(frameon=False, ncol=1, loc="upper left", bbox_to_anchor=(1.0, 1.0))
    fig.patch.set_alpha(0)
    ax.patch.set_alpha(0)
    fig.tight_layout()
    fig.savefig(path, transparent=True)
    plt.close(fig)


def paste_png(img, path, xy):
    """Lepi PNG sa providnoscu (npr. grafik iz bar_chart) na poziciju xy."""
    im = Image.open(path).convert("RGBA")
    base = img.convert("RGBA")
    base.alpha_composite(im, xy)
    img.paste(base.convert("RGB"))
