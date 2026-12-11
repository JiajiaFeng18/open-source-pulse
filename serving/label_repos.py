"""Optional AI step: Claude labels each repo's category from its README, then a person checks a sample.

1) python serving/label_repos.py            -> labels repos with a README in MongoDB (field claude_category)
                                               and writes output/final/label_check.csv (50 random repos)
2) open label_check.csv, put 1 or 0 in the "correct" column for each row
3) python serving/label_repos.py --score    -> accuracy saved to output/final/label_accuracy.json

Needs ANTHROPIC_API_KEY and MONGODB_URI in .env.
"""
import argparse
import csv
import json
import os
import random

import anthropic
from pymongo import MongoClient

CATEGORIES = ["AI / LLM", "Web frontend", "Backend / API", "DevOps / infrastructure", "Data / database",
              "Mobile", "Systems / language / compiler", "Security", "Developer tools", "Education / awesome list", "Other"]
MODEL = os.environ.get("CLAUDE_MODEL", "claude-haiku-5-5")
LIMIT = 800


def load_env():
    if os.path.exists(".env"):
        for line in open(".env"):
            if "=" in line and not line.strip().startswith("#"):
                k, v = line.strip().split("=", 1)
                os.environ.setdefault(k, v.strip().strip('"'))


def label(client, doc):
    prompt = (f"Classify this GitHub repository into exactly one category from this list: {CATEGORIES}.\n"
              f"Repository: {doc['repo_name']}\nDescription: {doc.get('description') or ''}\n"
              f"README (start):\n{(doc.get('readme') or '')[:3000]}\n\n"
              'Answer with JSON only: {"category": "<one of the list>"}')
    msg = client.messages.create(model=MODEL, max_tokens=50, messages=[{"role": "user", "content": prompt}])
    text = msg.content[0].text.strip()
    try:
        cat = json.loads(text[text.find("{"): text.rfind("}") + 1])["category"]
    except Exception:  # noqa: BLE001
        cat = "Other"
    return cat if cat in CATEGORIES else "Other"


def main():
    load_env()
    p = argparse.ArgumentParser()
    p.add_argument("--score", action="store_true")
    a = p.parse_args()
    if a.score:
        rows = list(csv.DictReader(open("output/final/label_check.csv")))
        marked = [r for r in rows if r["correct"] in ("0", "1")]
        acc = sum(int(r["correct"]) for r in marked) / len(marked)
        json.dump({"checked": len(marked), "accuracy": round(acc, 3)}, open("output/final/label_accuracy.json", "w"), indent=2)
        print(f"Hand check: {len(marked)} repos, accuracy {acc:.1%}")
        return

    coll = MongoClient(os.environ["MONGODB_URI"])["open_source_pulse"]["repos"]
    client = anthropic.Anthropic()
    docs = list(coll.find({"readme": {"$ne": None}, "claude_category": {"$exists": False}},
                          {"repo_name": 1, "description": 1, "readme": 1}).limit(LIMIT))
    print(f"Labeling {len(docs)} repos with {MODEL} ...")
    for i, d in enumerate(docs, 1):
        coll.update_one({"_id": d["_id"]}, {"$set": {"claude_category": label(client, d), "claude_model": MODEL}})
        if i % 100 == 0:
            print(f"  {i}/{len(docs)}")
    labeled = list(coll.find({"claude_category": {"$exists": True}}, {"repo_name": 1, "description": 1, "claude_category": 1}))
    random.seed(42)
    sample = random.sample(labeled, min(50, len(labeled)))
    with open("output/final/label_check.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["repo_name", "description", "claude_category", "correct"])
        for d in sample:
            w.writerow([d["repo_name"], (d.get("description") or "")[:150], d["claude_category"], ""])
    print("Wrote output/final/label_check.csv: mark 1/0 in 'correct', then run with --score")


if __name__ == "__main__":
    main()
