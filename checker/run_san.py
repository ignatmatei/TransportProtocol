#!/usr/bin/env python
from mininet.net import Mininet
from mininet.link import TCLink
from mininet.log import setLogLevel
import sys, time, os

sys.path.insert(0, os.path.dirname(__file__))
from topo import NetworkTopo, NetworkManager

# usage: run_san.py <san> [iterations]   san = asan | tsan
def main():
    san = sys.argv[1] if len(sys.argv) > 1 else "asan"
    iters = int(sys.argv[2]) if len(sys.argv) > 2 else 1
    test_files = ["lorem_100.txt", "router.jpg", "scan.txt", "lorem_1.txt"]
    cbin = "client.tsan" if san == "tsan" else "client.san"
    sbin = "server.tsan" if san == "tsan" else "server.san"
    if san == "tsan":
        env = "TSAN_OPTIONS=halt_on_error=0:second_deadlock_stack=1"
    else:
        env = "ASAN_OPTIONS=detect_leaks=0:abort_on_error=0:halt_on_error=0 UBSAN_OPTIONS=print_stacktrace=1:halt_on_error=0"

    topo = NetworkTopo()
    net = Mininet(topo=topo, link=TCLink, controller=None, waitConnected=True)
    net.start()
    nm = NetworkManager(net)

    for it in range(iters):
        nm.cleanup()
        nm.copy_binaries(test_files)
        nm.set_link()
        nm.enabled_corruption()            # the real multi test runs WITH corruption
        nm.h1.cmd("cp {} {}/client".format(cbin, nm.work_folder_h1))
        nm.h2.cmd("cp {} {}/server".format(sbin, nm.work_folder_h2))

        # TSan needs reduced ASLR on recent kernels, else "unexpected memory mapping".
        launch = "setarch -R " if san == "tsan" else ""
        num = len(test_files)
        nm.h2.popen("cd {} && {} {}./server {} > server.out 2> server.err".format(nm.work_folder_h2, env, launch, num), shell=True)
        time.sleep(3)
        for i in range(num):
            nm.h1.popen("cd {} && {} {}./client {} > client{}.out 2> client{}.err".format(nm.work_folder_h1, env, launch, test_files[i], i, i), shell=True)
        time.sleep(22)
        nm.cleanup()
        nm.disable_corruption()

        serr = nm.h2.cmd("cat {}/server.err".format(nm.work_folder_h2))
        cerrs = [nm.h1.cmd("cat {}/client{}.err".format(nm.work_folder_h1, i)) for i in range(num)]
        print("########## ITER {} ({}) ##########".format(it, san))
        finished = "Total time" in nm.h2.cmd("cat {}/server.out".format(nm.work_folder_h2))
        print("server finished in time: {}".format(finished))
        if serr.strip():
            print("---- SERVER.ERR ----\n{}".format(serr))
        for i, ce in enumerate(cerrs):
            if ce.strip():
                print("---- CLIENT{}.ERR ({}) ----\n{}".format(i, test_files[i], ce))
        oks = []
        for i in range(num):
            ok = False
            for j in test_files:
                if nm.h2.cmd("diff -q {}/{} {}/file{}.out".format(nm.work_folder_h1, j, nm.work_folder_h2, i)) == "":
                    ok = True; break
            oks.append(ok)
        print("diffs all match: {}  ({})".format(all(oks), oks))
        if not serr.strip() and all(not c.strip() for c in cerrs):
            print("(no sanitizer output)")

    net.stop()

if __name__ == '__main__':
    setLogLevel('critical')
    main()
