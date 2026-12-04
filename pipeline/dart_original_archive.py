"""Read the same periodic report from the OpenDART ZIP archive."""

import re
from html import unescape
from io import BytesIO
from pathlib import PurePosixPath
from zipfile import BadZipFile, ZipFile

from pipeline.dart_investments import parse_common_shares, parse_investment_table

HEADING = re.compile(r"<(TITLE|SUBTITLE|P)\b[^>]*>(.*?)</\1\s*>", re.I | re.S)
END_OF_SECTION = re.compile(r"</SECTION-\d+\s*>|<(?:TITLE|SUBTITLE)\b", re.I)
INVESTMENTS = re.compile(r"(?:[\d가-힣]+\.\s*)?타법인\s*출자\s*현황(?:\s*\(상세\))?")
SHARE_COUNT = re.compile(r"(?:\d+\.\s*)?주식의\s*총수\s*등")


def filing_sections(document, topic):
    for heading in HEADING.finditer(document):
        name = unescape(re.sub("<[^>]*>", "", heading[2])).strip()
        if not topic.fullmatch(name):
            continue
        end = END_OF_SECTION.search(document, heading.end())
        section = document[heading.end():end.start()] if end else document[heading.end():]
        yield re.sub(r"(<\s*/?\s*)(?:TU|TE)\b", r"\1TD", section, flags=re.I)


def read_archive_inputs(payload, receipt, day):
    try:
        with ZipFile(BytesIO(payload)) as archive:
            names = [name for name in archive.namelist() if name.lower().endswith(".xml")]
            main = next((name for name in names if PurePosixPath(name).name == receipt + ".xml"), None)
            if main is None and len(names) == 1:
                main = names[0]
            if main is None:
                return [], None
            document = archive.read(main).decode("utf-8-sig")
    except BadZipFile as exc:
        if re.search(rb"<status>0(?:13|14)</status>", payload):
            return [], None
        raise OSError("OpenDART 원본 ZIP 응답 오류") from exc

    investments = [
        rows for section in filing_sections(document, INVESTMENTS)
        if (rows := parse_investment_table(section, day, receipt))
    ]
    quantities = {
        shares for section in filing_sections(document, SHARE_COUNT)
        if (shares := parse_common_shares(section, day)) is not None
    }
    rows = investments[0] if investments and all(row == investments[0] for row in investments) else []
    return rows, quantities.pop() if len(quantities) == 1 else None
