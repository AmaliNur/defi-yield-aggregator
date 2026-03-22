from __future__ import annotations

import argparse
import sys
from pathlib import Path


def _load_reader():
    try:
        from pypdf import PdfReader  # type: ignore

        return PdfReader
    except ImportError:
        pass

    try:
        from PyPDF2 import PdfReader  # type: ignore

        return PdfReader
    except ImportError:
        pass

    raise SystemExit("Neither pypdf nor PyPDF2 is installed")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("pdf_path_parts", nargs="+")
    parser.add_argument("--start-page", type=int, default=1)
    parser.add_argument("--max-pages", type=int, default=0)
    args = parser.parse_args()

    pdf_path = Path(" ".join(args.pdf_path_parts))
    if not pdf_path.exists():
        raise SystemExit(f"PDF not found: {pdf_path}")

    reader_cls = _load_reader()
    reader = reader_cls(str(pdf_path))

    total_pages = len(reader.pages)
    start_page = max(1, min(args.start_page, total_pages))
    end_page = total_pages if args.max_pages <= 0 else min(start_page - 1 + args.max_pages, total_pages)

    print(f"PDF: {pdf_path}")
    print(f"Pages: {total_pages}")
    print(f"Extracting: {start_page}-{end_page}")
    print("---BEGIN TEXT---")

    for index in range(start_page - 1, end_page):
        page = reader.pages[index]
        text = page.extract_text() or ""
        print(f"\n--- PAGE {index + 1} ---\n")
        print(text)

    print("\n---END TEXT---")
    return 0


if __name__ == "__main__":
    sys.exit(main())
