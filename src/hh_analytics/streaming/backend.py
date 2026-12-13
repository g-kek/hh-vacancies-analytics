import json
import re
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

URL = "http://127.0.0.1:18087"
GRADES = {
    "lead": r"lead|team[ -]?lead|тимлид\w*|ведущ\w*|руководител\w*",
    "senior": r"senior|sr|сеньор\w*|старш\w*",
    "middle": r"middle|mid|мидд?л\w*",
    "junior": r"junior|jr|джун\w*|стаж[её]р\w*|начинающ\w*",
}
FORMATS = {
    "гибрид": r"гибрид\w*|hybrid|комбинированн\w* формат\w*",
    "удалённо": r"удал[её]н\w*|дистанционн\w*|remote|из дома",
    "офис": r"офис\w*|очно|на территории работодателя|on[ -]?site",
}


def classify(text, patterns, default):
    for label, pattern in patterns.items():
        if re.search(rf"\b(?:{pattern})\b", text.lower()):
            return label
    return default


def predict(name, description):
    grade = classify(name, GRADES, None)
    if not grade:
        grade = classify(description, GRADES, "unknown")
    text = re.sub(
        r"не удал[её]н\w*|удал[её]н\w* (?:работ\w* )?не предусмотрен\w*",
        "",
        f"{name} {description}",
        flags=re.I,
    )
    return {
        "grade": grade,
        "work_format": classify(text, FORMATS, "не указано"),
        "model": "regex-cpp-v1",
    }


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        row = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        result = predict(row["name"], row["description"])
        time.sleep(1)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(result).encode())


if __name__ == "__main__":
    HTTPServer(("127.0.0.1", 18087), Handler).serve_forever()
