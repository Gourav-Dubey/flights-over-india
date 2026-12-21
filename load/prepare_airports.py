"""
One-time script: download the free OurAirports list and keep Indian
large/medium airports that have an IATA code.
Usage: python load/prepare_airports.py  -> writes config/airports_in.csv
"""
import pandas as pd
URL = "https://davidmegginson.github.io/ourairports-data/airports.csv"
df = pd.read_csv(URL, keep_default_na=False)
df = df[(df["iso_country"] == "IN")
& (df["type"].isin(["large_airport", "medium_airport"]))
& (df["iata_code"] != "")]
out = df.rename(columns={"iata_code": "iata", "municipality": "city",
                         "latitude_deg": "latitude", "longitude_deg": "longitude"})
out = out[["iata", "name", "city", "latitude", "longitude", "type"]]
out.sort_values("iata").to_csv("config/airports_in.csv", index=False)
print(f"saved {len(out)} airports to config/airports_in.csv")
