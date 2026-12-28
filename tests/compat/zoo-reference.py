#!/usr/bin/env python3
"""Computes with the official libraries what zoo.py expects. Every text is computed alone.
usage: zoo-reference.py <directory of models> <output directory> [model ...]
Needs torch, transformers 5, sentence-transformers and Pillow 11: from 13 on, Pillow resizes high
pictures in another order, which changes single colours by one step."""
import base64, io, json, os, sys
import numpy as np
import torch
from PIL import Image

root, out, only = sys.argv[1], sys.argv[2], sys.argv[3:]
torch.manual_seed(0)
os.makedirs(out, exist_ok=True)
LONG = "The pump of line seven stopped at noon, and nobody knew why. The second shift found water in the housing. "
TEXTS = ["The machine stopped without warning", "Mașina s-a oprit fără avertisment, la ora 14:35!", "x", "A photo of a red square", "def f(x):\n    return x ** 2  # 平方",
         "Wie hoch ist der Druck im Kessel? 🙂 Ça dépend.", LONG * 3, LONG * 12, LONG * 60]
QUERIES = ["why did the pump stop?", "o poză cu un pătrat roșu"]


def pictures():
    rng = np.random.default_rng(1)
    y, x = np.mgrid[0:300, 0:500]
    waves = np.stack([127 + 120 * np.sin(x / 9), 127 + 120 * np.cos(y / 13), (x * y) % 256], -1).astype(np.uint8)
    red = np.zeros((224, 224, 3), np.uint8)
    red[60:160, 60:160, 0] = 255
    see_through = np.dstack([rng.integers(0, 256, (90, 64, 3)), np.full((90, 64), 128)]).astype(np.uint8)
    for a, kind in ((waves, "PNG"), (waves, "JPEG"), (red, "PNG"), (rng.integers(0, 256, (700, 411, 3)).astype(np.uint8), "PNG"), (see_through, "PNG"), (waves[:, :, 0], "PNG"), (waves, "WEBP")):
        f = io.BytesIO()
        Image.fromarray(a).save(f, kind, **({"quality": 92} if kind == "JPEG" else {"lossless": True} if kind == "WEBP" else {}))
        yield kind, f.getvalue()


def texts_of(path):
    from sentence_transformers import SentenceTransformer
    m = SentenceTransformer(path, device="cpu", model_kwargs={"torch_dtype": torch.float32, "attn_implementation": "eager"})
    # Without the step that makes all vectors equally long.
    steps = [s for s in m if type(s).__name__ != "Normalize"]
    prompts = m.prompts or {}

    def one(text, prompt):
        f = m.tokenize([(prompt or "") + text])
        for s in steps:
            f = s(f)
        return f["sentence_embedding"][0].float().tolist()
    with torch.no_grad():
        return {"documents": [one(t, prompts.get("document") or prompts.get("passage")) for t in TEXTS], "queries": [one(t, prompts.get("query")) for t in QUERIES]}


def both_of(path, kind):
    from transformers import AutoImageProcessor, AutoModel, AutoTokenizer
    m = AutoModel.from_pretrained(path, torch_dtype=torch.float32).eval()
    words, eyes = AutoTokenizer.from_pretrained(path), AutoImageProcessor.from_pretrained(path, use_fast=False)
    how = {"padding": "max_length", "max_length": 64} if kind == "siglip" else {}
    row = lambda r: (r if isinstance(r, torch.Tensor) else r.pooler_output)[0].tolist()
    text = lambda t: row(m.get_text_features(input_ids=words(t, truncation=True, return_tensors="pt", **how)["input_ids"]))
    see = lambda b: row(m.get_image_features(**eyes(Image.open(io.BytesIO(b)).convert("RGB"), return_tensors="pt")))
    with torch.no_grad():
        return {"documents": [text(t) for t in TEXTS], "queries": [text(t) for t in QUERIES], "seen": [see(b) for _, b in pictures()]}


for owner in sorted(os.listdir(root)):
    for name in sorted(os.listdir(os.path.join(root, owner))):
        path, model = os.path.join(root, owner, name), f"{owner}/{name}"
        if only and model not in only:
            continue
        kind = json.load(open(path + "/config.json"))["model_type"]
        r = both_of(path, kind) if kind in ("clip", "siglip") else texts_of(path)
        r.update(model=model, texts=TEXTS, asked=QUERIES)
        if "seen" in r:
            r["pictures"] = [[k, base64.b64encode(b).decode()] for k, b in pictures()]
        json.dump(r, open(f"{out}/{owner}--{name}.json", "w"))
        print(model, kind, len(r["documents"][0]), flush=True)
