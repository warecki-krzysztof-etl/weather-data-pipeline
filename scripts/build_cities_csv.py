import csv
from pathlib import Path

INPUT_TXT = Path("./data/reference/cities15000.txt")
OUTPUT_CSV = Path("./data/reference/cities.csv")

ID = 0
NAME = 1
LAT = 4
LON = 5
COUNTRY = 8
POP = 14

def main() -> None:
    if not INPUT_TXT.exists():
        raise FileNotFoundError(f"Brak pliku {INPUT_TXT}")

    rows = []
    with INPUT_TXT.open("r",
                        encoding = "UTF-8") as f:
        reader = csv.reader(f, delimiter = "\t",
                            quoting = csv.QUOTE_NONE)

        for cols in reader:
            if (len(cols) <= POP):
                continue

            try:
                pop = int(cols[POP])
                lat = float(cols[LAT])
                lon = float(cols[LON])
            except ValueError:
                continue

            rows.append({
                "geo_name_id" : cols[ID],
                "city": cols[NAME],
                "country": cols[COUNTRY],
                "latitude": lat,
                "longitude": lon,
                "population": pop,
            })


    TOP_500_WORLD = sorted(rows, 
                     key = lambda r: r["population"],
                     reverse=True)[:400]

    POLAND_TOP_50 = sorted((r for r in rows if r["country"] == "PL"),
                           key = lambda r : r["population"],
                           reverse = True)[:10]

    SELECTED_BY_ID = {}
    for r in TOP_500_WORLD + POLAND_TOP_50:
        SELECTED_BY_ID[r["geo_name_id"]] = r

    selected = list(SELECTED_BY_ID.values())

    OUTPUT_CSV.parent.mkdir(parents=True,
                            exist_ok=True)

    with OUTPUT_CSV.open("w", 
                        newline = "",
                        encoding="UTF-8") as output:
        writer = csv.DictWriter(
            output, 
            fieldnames = ["geo_name_id", "city", "country", "latitude", "longitude", "population"],

        )
        writer.writeheader()
        writer.writerows(selected)

        print(f"Saved {len(selected)} cities to {OUTPUT_CSV}")

if __name__ == "__main__":
        main()
