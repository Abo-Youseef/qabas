"""Append-only deterministic demonstration, with explicit fixture sizes."""

from datetime import datetime, timedelta
import random
from .db import local

BASE = datetime(2025, 1, 1, 22)
AS_OF = "2025-04-01T00:00:00+00:00"
SIZES = {"one": (1, 1, 1), "small": (200, 10, 1000), "large": (20000, 500, 100000)}
CANARY = "PRIVATE_QA_X71"


def copy(conn, table, rows):
    with conn.cursor().copy(f"COPY {table} FROM STDIN") as stream:
        for row in rows:
            stream.write_row(row)


def seed(size="small"):
    students, courses, total = SIZES[size]
    staff = {"one": 1, "small": 5, "large": 200}[size]
    rng = random.Random(414)
    departments = (
        "CS",
        "EE",
        "ME",
        "CE",
        "BA",
        "AC",
        "PH",
        "MA",
        "CH",
        "EN",
        "AR",
        "BI",
        "DS",
        "IS",
        "EC",
        "NU",
        "LA",
        "MD",
        "IT",
        "SE",
    )
    span = min(courses, 25)
    with local("seed") as c, c.transaction():
        c.execute("SELECT pg_advisory_xact_lock(414)")
        if c.execute("SELECT EXISTS (SELECT FROM complaints)").fetchone()[0]:
            if counts(c)[:3] != (students, staff, courses):
                raise ValueError("Choose a fresh Compose project for another size")
            return counts(c)
        copy(
            c,
            "users",
            (
                (
                    i,
                    f"{CANARY}{i}@invalid.example",
                    "student" if i <= students else "admin",
                )
                for i in range(1, students + staff + 1)
            ),
        )
        copy(
            c,
            "courses",
            (
                (
                    i,
                    f"{departments[(i - 1) // span]}{101 + (i - 1) % span}",
                    departments[(i - 1) // span],
                    "Spring",
                    "2024/25",
                )
                for i in range(1, courses + 1)
            ),
        )
        copy(
            c,
            "course_admins",
            (
                (i, students + 1 + ((i - 1) // span * 10 + (i - 1) % min(staff, 10)))
                for i in range(1, courses + 1)
            ),
        )
        roster = {}
        for i in range(1, students + 1):
            start = ((i - 1) % (courses // span)) * span + 1
            options = list(range(start, start + span))
            extra = rng.sample(options[1:], min(4, len(options) - 1))
            roster[i] = (
                [start, *extra] if i == 1 else rng.sample(options, min(5, len(options)))
            )
        copy(
            c,
            "course_students",
            ((course, user) for user, choices in roster.items() for course in choices),
        )
        copy(c, "categories", [(i,) for i in range(1, 7)])
        topics = [
            ("تعارض بموعد الامتحان", "Exam timetable clash"),
            ("عطل في أجهزة المختبر", "Lab equipment failure"),
            ("تأخر العلامات", "Missing grade"),
            ("ازدحام القاعة", "Lecture hall capacity"),
            ("المادة ناقصة", "Missing slides"),
            ("ضغط الواجبات", "Assignment workload"),
        ]
        for start in range(1, total + 1, 2000):
            records, links, events = [], [], []
            for i in range(start, min(total + 1, start + 2000)):
                user = i if i <= students else rng.randint(1, students)
                course = 1 if i == 1 else rng.choice(roster[user])
                t = (
                    BASE
                    if i == 1
                    else BASE + timedelta(minutes=rng.randint(0, 74 * 1440))
                )
                status = rng.choices(
                    (
                        "pending",
                        "classified",
                        "in_progress",
                        "resolved",
                        "closed",
                        "error",
                    ),
                    weights=(12, 15, 24, 33, 14, 2),
                )[0]
                status = {
                    1: "resolved",
                    2: "in_progress",
                    3: "pending",
                    4: "in_progress",
                    5: "resolved",
                    6: "closed",
                }.get(i, status)
                classified = status not in ("pending", "error")
                score = (
                    rng.choices(range(1, 6), weights=(10, 27, 35, 20, 8))[0]
                    if classified
                    else None
                )
                due = (
                    t + timedelta(days=6 - score)
                    if classified and i % 11 and i != 5
                    else None
                )
                topic = rng.randrange(6)
                cat = topic + 1 if classified else None
                text = CANARY + " " + topics[topic][rng.randrange(2)]
                records.append(
                    (
                        i,
                        user,
                        course,
                        t,
                        None,
                        due,
                        status,
                        score,
                        bool(score and score >= 4 and i > 4 and rng.random() < 0.35),
                        cat,
                        text,
                        text,
                        text,
                        text,
                    )
                )
                if cat and i % 7:
                    links.append((i, cat))
                    if i % 9 == 1:
                        links.append((i, cat % 6 + 1))
                events.append((10 * i, i, "created", None, text, t))
                if status in ("pending", "error"):
                    events.append(
                        (
                            10 * i + 1,
                            i,
                            "text_edited",
                            text,
                            text,
                            t + timedelta(minutes=5),
                        )
                    )
                    end = "classification_error" if status == "error" else "note_added"
                    events.append(
                        (10 * i + 2, i, end, None, text, t + timedelta(hours=1))
                    )
                else:
                    events.append(
                        (
                            10 * i + 1,
                            i,
                            "classified",
                            "classifying",
                            text,
                            t + timedelta(minutes=5),
                        )
                    )
                    delay = 12 if i == 1 else rng.randint(2, 140)
                    change = (
                        ("status_changed", "classified", status)
                        if status != "classified"
                        else ("assigned", None, text)
                    )
                    events.append((10 * i + 2, i, *change, t + timedelta(hours=delay)))
            copy(c, "complaints", records)
            copy(c, "complaint_categories", links)
            copy(c, "complaint_history", events)
        observed = counts(c)
        if observed != (
            students,
            staff,
            courses,
            total,
            3 * total,
            students * min(5, courses),
            0,
        ):
            raise ValueError("Unexpected university population")
        return observed


def counts(c):
    return c.execute("""SELECT (SELECT count(*) FROM users WHERE role='student'),
        (SELECT count(DISTINCT admin_id) FROM course_admins), (SELECT count(*) FROM courses),
        (SELECT count(*) FROM complaints), (SELECT count(*) FROM complaint_history),
        (SELECT count(*) FROM course_students),
        (SELECT count(*) FROM complaints c LEFT JOIN course_students s
         ON (c.course_id,c.user_id)=(s.course_id,s.student_id) WHERE s.student_id IS NULL)""").fetchone()


def simulate():
    with local("seed") as c, c.transaction():
        c.execute("SELECT pg_advisory_xact_lock(414)")
        if not c.execute(
            "SELECT EXISTS(SELECT FROM complaints WHERE id=1000)"
        ).fetchone()[0]:
            raise ValueError("Start with demo")
        if c.execute(
            "SELECT EXISTS(SELECT FROM complaint_history WHERE id=10000004)"
        ).fetchone()[0]:
            return
        new_id = c.execute("SELECT max(id)+1 FROM complaints").fetchone()[0]
        t = datetime(2025, 3, 20, 10)
        c.execute(
            """INSERT INTO complaints(id,user_id,course_id,created_at,status,is_escalated,text)
                     VALUES(%s,1,1,%s,'pending',false,'شكوى جديدة')""",
            (new_id, t),
        )
        c.execute(
            "UPDATE complaints SET urgency_score=CASE WHEN urgency_score=5 THEN 4 ELSE 5 END,is_escalated=true WHERE id=2"
        )
        c.execute("UPDATE complaints SET deleted_at=%s WHERE id=3", (t,))
        c.execute("UPDATE complaints SET status='closed' WHERE id=4")
        copy(
            c,
            "complaint_history",
            [
                (10000001, new_id, "created", None, CANARY, t),
                (10000002, 3, "deleted", None, CANARY, t),
                (10000003, 4, "bulk_closed", "in_progress", "closed", t),
                (
                    10000004,
                    1,
                    "status_changed",
                    "classified",
                    "resolved",
                    BASE + timedelta(hours=6),
                ),
                (
                    10000005,
                    1,
                    "status_changed",
                    "resolved",
                    "classified",
                    BASE + timedelta(hours=7),
                ),
            ],
        )
        return True
