"""Map the checked PeMS shortlist using official county and highway geometry."""
from pathlib import Path
import hashlib
import json
import math
import argparse

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.path import Path as PolygonPath
import pandas as pd

ORIGIN = (-117.8, 33.65)


def project(coordinates):
    """Local equirectangular coordinates, miles, with north up."""
    lon, lat = coordinates[:2]
    return [(lon-ORIGIN[0])*69.0934*math.cos(math.radians(ORIGIN[1])),
            (lat-ORIGIN[1])*69.0934]


def lines(geometry):
    if geometry["type"] == "LineString":
        return [geometry["coordinates"]]
    if geometry["type"] == "Polygon":
        return geometry["coordinates"]
    if geometry["type"] in {"MultiLineString", "MultiPolygon"}:
        if geometry["type"] == "MultiPolygon":
            return [ring for polygon in geometry["coordinates"] for ring in polygon]
        return geometry["coordinates"]
    raise ValueError("Unsupported map geometry")


def shortlist(rankings):
    top = rankings.sort_values(["recurrence", "mean_episode_min", "station_id"],
                               ascending=[False, False, True], kind="stable").head(10).copy()
    if len(top) != 10 or top.section_id.duplicated().any():
        raise ValueError("The map requires ten unique qualified sections")
    if not (top.Latitude.between(33, 35) & top.Longitude.between(-119, -117)).all():
        raise ValueError("A priority location has missing or invalid coordinates")
    top.insert(0, "priority", range(1, 11))
    return top


def build(root):
    root = Path(root)
    output = root / "examples/final/map"
    output.mkdir(parents=True, exist_ok=True)
    sources = json.loads((root / "data/context/sources.json").read_text())
    for source in sources:
        payload = (root / "data/context" / source["file"]).read_bytes()
        if hashlib.sha256(payload).hexdigest() != source["sha256"]:
            raise ValueError("Geographic source checksum does not match the manifest")
        if len(json.loads(payload)["features"]) != source["features"]:
            raise ValueError("Geographic source feature count does not match the manifest")
    top = shortlist(pd.read_csv(root / "examples/final/rankings.csv"))
    county = json.loads((root / "data/context/orange_county.geojson").read_text())
    roads = json.loads((root / "data/context/orange_county_highways.geojson").read_text())
    boundary = [list(map(project, ring)) for f in county["features"] for ring in lines(f["geometry"])]
    highway_lines = [{"route": f["properties"]["Route"], "points": list(map(project, path))}
                     for f in roads["features"] for path in lines(f["geometry"])]
    xy = [project([r.Longitude, r.Latitude]) for r in top.itertuples()]
    assert all(any(PolygonPath(ring).contains_point(point) for ring in boundary) for point in xy)
    top["x_miles"] = [p[0] for p in xy]
    top["y_miles"] = [p[1] for p in xy]
    top.to_csv(output / "priority_locations.csv", index=False)
    points = [dict(priority=int(r.priority), station_id=int(r.station_id), section_id=r.section_id,
                   name=r.Name, freeway=int(r.Fwy), direction=r.Dir, latitude=r.Latitude,
                   longitude=r.Longitude, x=r.x_miles, y=r.y_miles,
                   recurrence=r.recurrence, mean_episode_min=r.mean_episode_min,
                   affected_days=int(r.congested_days), eligible_days=int(r.eligible_days))
              for r in top.itertuples()]
    extent = {"xmin": -22, "xmax": 24, "ymin": -25, "ymax": 28}
    data = {"projection": "Local equirectangular approximation in miles; north up",
            "origin_lon_lat": ORIGIN, "extent": extent, "boundary": boundary,
            "highways": highway_lines, "priorities": points}
    (output / "map_data.json").write_text(json.dumps(data, separators=(",", ":")))
    plt.rcParams.update({"font.family":"DejaVu Sans", "font.size":11,
                         "svg.hashsalt":"pems-priority-map", "figure.facecolor":"#FAFAF7"})
    fig = plt.figure(figsize=(14, 8.5), facecolor="#FAFAF7")
    ax = fig.add_axes([.04,.28,.30,.58])
    focus = fig.add_axes([.37,.28,.59,.58])
    for a in [ax, focus]:
        a.set_facecolor("#FAFAF7")
        for line in boundary:
            a.fill(*zip(*line), color="#EAF0EF", edgecolor="#6B8585", linewidth=.9)
        for road in highway_lines:
            a.plot(*zip(*road["points"]), color="#AABDBB", linewidth=.9, zorder=2)
        a.set_aspect("equal");a.set_xticks([]);a.set_yticks([])
    offsets = {1:(8,10),2:(8,-14),3:(-15,-20),4:(9,-15),5:(-12,14),
               6:(-5,12),7:(-18,-10),8:(7,8),9:(10,0),10:(18,2)}
    for point in reversed(points):
        color = "#BB592F" if point["priority"] <= 3 else "#2D6A72"
        for a in [ax, focus]:
            a.scatter(point["x"], point["y"], s=100 if point["priority"]<=3 else 40,
                      color=color, edgecolors="#FAFAF7", linewidth=.8, zorder=5)
        focus.annotate(str(point["priority"]), (point["x"],point["y"]),
                       xytext=offsets[point["priority"]], textcoords="offset points",
                       color=color, weight="bold", fontsize=12,
                       arrowprops={"arrowstyle":"-", "color":color,"lw":.6}, zorder=6)
    focus.set_xlim(-11, 7);focus.set_ylim(3,17.5)
    focus.set_title("Northern county focus · ranked sections",fontsize=15,pad=14)
    for spine in focus.spines.values():spine.set_edgecolor("#BAC8C7")
    for label,x,y in [("SR-91",1.5,16),("I-5",-8,10),("SR-55",-2.4,10.8)]:
        focus.text(x,y,label,color="#5C6B70",fontsize=11)
    ax.set_xlim(-22,24);ax.set_ylim(-25,28);ax.set_axis_off()
    ax.set_title("Orange County",fontsize=15,pad=14)
    ax.text(-17,-9,"Pacific Ocean",fontsize=11,color="#7C9495",style="italic")
    for i,p in enumerate(points[:3]):
        route=("I-" if p["freeway"]==5 else "SR-")+str(p["freeway"])+" "+p["direction"]
        x=.055+i*.32
        fig.text(x,.18,f"{p['priority']}. {p['name']} · {route}",weight="bold",fontsize=14,color="#172D3B")
        fig.text(x,.105,f"{100*p['recurrence']:.1f}% recurrence\n{p['mean_episode_min']:.1f} min / eligible weekday",fontsize=13,color="#2D6A72")
    fig.suptitle("Where should investigation begin?",x=.055,y=.98,ha="left",fontsize=25,weight="bold",color="#172D3B")
    fig.text(.055,.052,"Top ten of 321 qualified sections. Nearby detectors may observe the same queue.",fontsize=11,color="#5C6B70")
    fig.text(.055,.015,"Sources: checked PeMS rankings; U.S. Census Bureau TIGERweb; Caltrans State Highway Network.",fontsize=10,color="#5C6B70")
    for ext in ["png","svg"]:fig.savefig(output / ("priority_map."+ext),dpi=180,bbox_inches="tight",metadata={"Date":None} if ext=="svg" else None)
    plt.close(fig)
    report = {"mapped_sections":10,"qualified_sections":len(pd.read_csv(root/"examples/final/rankings.csv")),
              "coordinates_match_rankings":True,"all_priority_points_inside_county":True,
              "metrics_changed":False,"geographic_source_hashes_match":True,"sources":sources,
              "rankings_sha256":hashlib.sha256((root/"examples/final/rankings.csv").read_bytes()).hexdigest(),
              "interpretation":"Historical investigation priorities, not independent bottlenecks or causal diagnoses. Geographic layers supply context only."}
    (output/"map_checks.json").write_text(json.dumps(report,indent=2))
    return data


if __name__ == "__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root",default=str(Path(__file__).resolve().parents[1]))
    args=parser.parse_args();build(args.root)
