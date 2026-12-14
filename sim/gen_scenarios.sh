#!/usr/bin/env bash
set -e
WEST_SRC=$1; EAST_SINK=$2; SIDE_SRC=$3
NET=sim/milli_egemenlik_sade.net.xml
OUT=sim/scenarios
mkdir -p "$OUT"

cat > "$OUT/surge_s2.flow.xml" << XML
<routes>
  <flow id="surge_ana" from="$WEST_SRC" to="$EAST_SINK" begin="900" end="1800" vehsPerHour="450" departLane="best" departSpeed="max"/>
</routes>
XML
cat > "$OUT/surge_s3.flow.xml" << XML
<routes>
  <flow id="surge_yan" from="$SIDE_SRC" to="$EAST_SINK" begin="900" end="1800" vehsPerHour="900" departLane="best" departSpeed="max"/>
</routes>
XML

for seed in 11 22 33; do
  python "$SUMO_HOME/tools/randomTrips.py" -n "$NET" -b 0 -e 3600 -p 5 --seed "$seed" \
    --fringe-factor 10 --min-distance 300 --prefix bg \
    --trip-attributes 'departLane="best" departSpeed="max"' \
    -o "$OUT/trips_$seed.xml" -r "$OUT/S1_seed$seed.rou.xml" --validate
  duarouter -n "$NET" --route-files "$OUT/S1_seed$seed.rou.xml,$OUT/surge_s2.flow.xml" \
    -o "$OUT/S2_seed$seed.rou.xml" --ignore-errors --no-warnings
  duarouter -n "$NET" --route-files "$OUT/S1_seed$seed.rou.xml,$OUT/surge_s3.flow.xml" \
    -o "$OUT/S3_seed$seed.rou.xml" --ignore-errors --no-warnings
done

rm -f "$OUT"/trips_*.xml "$OUT"/*.alt.xml
ls "$OUT"
