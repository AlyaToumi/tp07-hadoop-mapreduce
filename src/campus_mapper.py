
#!/usr/bin/env python3

import sys
import csv

# Select objective: A or B
OBJECTIVE = "A"

reader = csv.reader(sys.stdin)

for row in reader:
    if not row or row[0] == "event_id":
        continue

    if len(row) != 5:
        continue

    event_id, student_id, event_type, department, event_time = row

    # Objective A: Count check-ins by department
    if OBJECTIVE == "A":
        if event_type.strip() == "check-in":
            print(f"{department.strip()}\t1")

    # Objective B: Count all events by type
    elif OBJECTIVE == "B":
        if event_type.strip():
            print(f"{event_type.strip()}\t1")
