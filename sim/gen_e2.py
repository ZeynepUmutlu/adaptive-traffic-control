import sys
import sumolib

net_file, out_file, *tls_ids = sys.argv[1:]
net = sumolib.net.readNet(net_file, withPrograms=True)

with open(out_file, "w") as f:
    f.write("<additional>\n")
    for tid in tls_ids:
        lanes = {conn[0] for conn in net.getTLS(tid).getConnections()}
        for lane in sorted(lanes, key=lambda l: l.getID()):
            length = lane.getLength()
            det_len = min(50.0, length)
            pos = max(0.0, length - det_len)
            f.write(
                f'  <laneAreaDetector id="e2_{lane.getID()}" lane="{lane.getID()}" '
                f'pos="{pos:.1f}" length="{det_len:.1f}" friendlyPos="true" file="NUL"/>\n'
            )
    f.write("</additional>\n")
