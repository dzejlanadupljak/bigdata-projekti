#!/usr/bin/env bash
# P2 - korak 1: pravljenje SUMO scenarija za GRAZ (Austrija) i pokretanje simulacije.
# Pokrece se na racunaru gde je instaliran SUMO (https://sumo.dlr.de/docs/Downloads.php),
# sa postavljenom promenljivom SUMO_HOME.  (Mac: brew install --cask sumo  ili  pip install eclipse-sumo)
#
# Alternativa sa GUI-jem: python $SUMO_HOME/tools/osmWebWizard.py -> izaberi Graz,
# pa samo pokreni sumo sa ovim sumocfg-om (vidi README).
#
#   END=7200 PERIOD=0.5 bash p2/sumo/build_scenario.sh
set -euo pipefail
cd "$(dirname "$0")"
: "${SUMO_HOME:?Postavi SUMO_HOME (npr. export SUMO_HOME=/opt/homebrew/share/sumo)}"
PY="${PYTHON:-python3}"
BBOX="${BBOX:-15.400,47.045,15.480,47.095}"   # zapad,jug,istok,sever - centar Graza (Austrija)
END="${END:-7200}"          # trajanje simulacije u sekundama (2h)
PERIOD="${PERIOD:-0.5}"     # na koliko sekundi se ubacuje novo putnicko vozilo (manje = gusci saobracaj)
mkdir -p osm output

echo ">> 1/5 Preuzimam OSM mapu (bbox=$BBOX)"
if ! ls osm/*.osm.xml* >/dev/null 2>&1; then
  "$PY" "$SUMO_HOME/tools/osmGet.py" --bbox "$BBOX" --prefix graz --output-dir osm || true
  # Overpass sve cesce odbija zahteve bez User-Agent-a (HTTP 406) -> rezervno preuzimanje curl-om
  if ! ls osm/*.osm.xml* >/dev/null 2>&1; then
    curl -fSL --retry 3 -A "bigdata-student-project (SUMO osm download)" \
      -o osm/graz_bbox.osm.xml "https://overpass-api.de/api/map?bbox=$BBOX" || rm -f osm/graz_bbox.osm.xml
  fi
  # Overpass preopterecen (502/504) -> gotov izvod za Graz sa BBBike-a, isecen na bbox
  if ! ls osm/*.osm.xml* >/dev/null 2>&1; then
    [[ -f osm/Graz.osm.gz ]] || curl -fSL -A "bigdata-student-project" -o osm/Graz.osm.gz \
      https://download.bbbike.org/osm/bbbike/Graz/Graz.osm.gz
    "$PY" crop_osm.py --input osm/Graz.osm.gz --bbox "$BBOX" --out osm/graz_bbox.osm.xml
  fi
fi
OSM=$(ls osm/*bbox.osm.xml* | head -1)

echo ">> 2/5 netconvert -> graz.net.xml"
netconvert --osm-files "$OSM" -o graz.net.xml \
  --geometry.remove --ramps.guess --roundabouts.guess --junctions.join \
  --tls.guess-signals --tls.discard-simple --tls.join --tls.default-type actuated \
  --output.street-names --output.original-names \
  --keep-edges.by-vclass passenger --remove-edges.isolated \
  --no-turnarounds.except-deadend true

echo ">> 3/5 Generisem saobracaj (randomTrips)"
T="$SUMO_HOME/tools/randomTrips.py"
"$PY" "$T" -n graz.net.xml -o passenger.trips.xml -r passenger.rou.xml -b 0 -e "$END" \
  -p "$PERIOD" --fringe-factor 5 --min-distance 300 --validate --prefix car \
  --vehicle-class passenger --trip-attributes 'departLane="best" departSpeed="max"'
"$PY" "$T" -n graz.net.xml -o truck.trips.xml -r truck.rou.xml -b 0 -e "$END" \
  -p "$("$PY" -c "print($PERIOD*10)")" --fringe-factor 10 --min-distance 600 --validate --prefix truck \
  --vehicle-class truck --trip-attributes 'departLane="best"'
"$PY" "$T" -n graz.net.xml -o bus.trips.xml -r bus.rou.xml -b 0 -e "$END" \
  -p "$("$PY" -c "print($PERIOD*20)")" --min-distance 1000 --validate --prefix bus \
  --vehicle-class bus --trip-attributes 'departLane="best"'

cat > graz.sumocfg <<CFG
<?xml version="1.0" encoding="UTF-8"?>
<configuration>
  <input>
    <net-file value="graz.net.xml"/>
    <route-files value="passenger.rou.xml,truck.rou.xml,bus.rou.xml"/>
  </input>
  <time><begin value="0"/><end value="$END"/><step-length value="1"/></time>
  <processing>
    <ignore-route-errors value="true"/>
    <time-to-teleport value="300"/>
  </processing>
  <output>
    <fcd-output value="output/fcd.xml"/>
    <fcd-output.geo value="true"/>
    <emission-output value="output/emission.xml"/>
  </output>
  <report><no-step-log value="true"/><duration-log.statistics value="true"/></report>
</configuration>
CFG

echo ">> 4/5 Pokrecem simulaciju (FCD + Emission output)"
sumo -c graz.sumocfg
ls -lh output/

echo ">> 5/5 Ulice (edges.csv) i prostorni entiteti (entities.csv)"
"$PY" extract_edges.py --net graz.net.xml --out ../../data/sumo/edges.csv
"$PY" fetch_entities.py --bbox "$BBOX" --out ../../data/sumo/entities.csv || \
  "$PY" fetch_entities.py --bbox "$BBOX" --osm-file "$OSM" --out ../../data/sumo/entities.csv
echo "Sledeci korak: python p2/sumo/sumo_to_csv.py"
