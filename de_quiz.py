"""Multiple choice data engineering interview practice. No Spark needed.

    python de_quiz.py            start the quiz
    python de_quiz.py --check    check de_questions.txt after editing it
From Jupyter:  import de_quiz; de_quiz.main([])
"""
import json
import os
import random
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
BANK = os.path.join(HERE, "de_questions.txt")
SAVED = os.path.join(HERE, "de_quiz_progress.json")
COLOR = (sys.stdout.isatty() or "ipykernel" in sys.modules) and "NO_COLOR" not in os.environ
if COLOR and os.name == "nt":
    os.system("")


def paint(text, code):
    return f"\033[{code}m{text}\033[0m" if COLOR else text


def load(path=BANK):
    questions, topic, item = [], "General", None
    with open(path, encoding="utf-8") as f:
        lines = f.read().splitlines()
    for number, line in enumerate(lines[1:], 2):
        mark, _, text = line.partition(" ")
        if mark == "#":
            topic = text.strip()
        elif mark in ("Q:", "H:"):
            item = {"topic": topic, "q": text.strip(), "right": None, "wrong": [], "why": [],
                    "reasons": {}, "hard": mark == "H:"}
            questions.append(item)
        elif mark in ("+", "-", "!") and item:
            if mark == "+":
                item["right"] = text.strip()
            elif mark == "-":
                option, _, reason = text.strip().partition(" ~ ")
                item["wrong"].append(option)
                item["reasons"][option] = reason
            else:
                item["why"].append(text.strip())
        elif line.strip():
            sys.exit(f"{path}, line {number}: not understood: {line}")
    bad = [q["q"] for q in questions if not q["right"] or not q["wrong"]]
    if bad:
        sys.exit("These questions need one + answer and at least one - answer: " + "; ".join(bad))
    return questions


def load_progress():
    try:
        with open(SAVED, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


def save(progress):
    try:
        with open(SAVED, "w", encoding="utf-8") as f:
            json.dump(progress, f, indent=1)
    except OSError as exc:
        print(f"(could not save progress: {exc})")


def explain(item, chosen):
    """The answer, the reasoning, and what is wrong with the other options."""
    print(paint(f"Correct answer: {item['right']}", "32"))
    for n, text in enumerate(item["why"]):
        print(paint(("Why: " if n == 0 else "Go deeper: ") + text, "35"))
    reasons = [(o, item["reasons"].get(o)) for o in item["wrong"] if item["reasons"].get(o)]
    if reasons:
        print("Why not the others:")
        for option, reason in sorted(reasons, key=lambda r: r[0] != chosen):
            mine = " (your choice)" if option == chosen else ""
            print(paint(f"  x {option}{mine}: {reason}", "33"))


def ask(item, label):
    """Returns (True/False, correct text), or (None, ..) to stop."""
    options = [item["right"], *item["wrong"]]
    random.shuffle(options)
    letters = "ABCDEFGH"[: len(options)]
    print("\n" + paint(f"{label} [{item['topic']}]", "36"))
    print(paint(item["q"], "1"))
    for letter, option in zip(letters, options):
        print(f"  {letter}) {option}")
    while True:
        answer = input("Your answer (s = skip, q = stop): ").strip().upper()
        if answer == "Q":
            return None
        if answer == "S":
            return False, "skipped"
        if len(answer) == 1 and answer in letters:
            chosen = options[letters.index(answer)]
            return chosen == item["right"], chosen
        print(f"Type one of: {', '.join(letters)}")


def quiz(questions, progress, interview=False, minutes=0):
    deadline = time.time() + minutes * 60 if minutes else None
    results = []
    for n, item in enumerate(questions, 1):
        label = f"Question {n} of {len(questions)}"
        if deadline:
            label += f", {max(0, int(deadline - time.time()) // 60)} min left"
        got = ask(item, label)
        if got is None:
            break
        if deadline and time.time() > deadline:
            print(paint("Time is up.", "1;31"))
            break
        ok, chosen = got
        results.append((item, ok, chosen))
        progress[item["q"]] = ok
        save(progress)
        if not interview:
            print(paint("PASS", "1;32") if ok else paint("FAIL", "1;31"))
            explain(item, chosen)
    if not results:
        return
    right = sum(ok for _, ok, _ in results)
    total = len(questions) if interview else len(results)
    print(paint(f"\nScore: {right} of {total} ({100 * right // total}%)", "1"))
    topics = {}
    for item, ok, _ in results:
        done = topics.setdefault(item["topic"], [0, 0])
        done[0] += ok
        done[1] += 1
    for topic, (good, asked) in sorted(topics.items(), key=lambda t: t[1][0] / t[1][1]):
        print(f"  {good}/{asked}  {topic}")
    if interview:
        for item, ok, chosen in results:
            if not ok:
                print(f"\n{paint(item['q'], '1')}\n  You: {chosen}")
                explain(item, chosen)


def pick_topics(questions):
    topics = list(dict.fromkeys(q["topic"] for q in questions))
    for n, topic in enumerate(topics, 1):
        print(f"  {n:>2}. {topic} ({sum(q['topic'] == topic for q in questions)})")
    typed = input("Topic numbers, e.g. 6,8,12 (Enter for all): ").replace(",", " ").split()
    chosen = {topics[int(t) - 1] for t in typed if t.isdecimal() and 0 < int(t) <= len(topics)}
    if typed and not chosen:
        print("No such topic.")
        return []
    pool = [q for q in questions if not chosen or q["topic"] in chosen]
    level = input("Difficulty: 1 basic, 2 scenario (Enter for both): ").strip()
    return [q for q in pool if level not in ("1", "2") or q["hard"] == (level == "2")]


def pick(pool, progress, default):
    typed = input(f"How many questions? (Enter for {min(default, len(pool))}): ").strip()
    count = int(typed) if typed.isdecimal() and int(typed) > 0 else default
    random.shuffle(pool)
    pool.sort(key=lambda q: {None: 0, False: 1, True: 2}[progress.get(q["q"])])  # new, then missed
    chosen = pool[:count]
    random.shuffle(chosen)
    return chosen


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    questions = load()
    if "--check" in argv:
        print(f"{len(questions)} questions, format is fine.")
        return
    progress = load_progress()
    try:
        while True:
            missed = [q for q in questions if progress.get(q["q"]) is False]
            passed = sum(progress.get(q["q"]) is True for q in questions)
            print(f"\nDATA ENGINEERING QUIZ: {passed} of {len(questions)} passed")
            print("  1) Practice by topic (answer and explanation after each)")
            print("  2) Mock interview (timed, results at the end)")
            print(f"  3) Retry missed questions ({len(missed)})")
            print("  q) Quit")
            choice = input("Choose: ").strip().lower()
            if choice == "q":
                return
            if choice == "3" and missed:
                random.shuffle(missed)
                quiz(missed, progress)
            elif choice in ("1", "2"):
                pool = pick_topics(questions)
                if not pool:
                    continue
                chosen = pick(pool, progress, 10 if choice == "1" else 30)
                if choice == "1":
                    quiz(chosen, progress)
                else:
                    typed = input("Minutes? (Enter for 30): ").strip()
                    quiz(chosen, progress, True, int(typed) if typed.isdecimal() and int(typed) > 0 else 30)
    except (KeyboardInterrupt, EOFError):
        print("\nBye. Your progress is saved.")


if __name__ == "__main__":
    main()