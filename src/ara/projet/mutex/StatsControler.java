package ara.projet.mutex;

import peersim.config.Configuration;
import peersim.core.Control;
import peersim.core.Network;

public class StatsControler implements Control {

    private static final String PAR_PROTO = "protocol";
    private final int pid;

    public StatsControler(String prefix) {
        pid = Configuration.getPid(prefix + "." + PAR_PROTO);
    }

    @Override
    public boolean execute() {
        long totalRequests = 0;
        long totalTokens = 0;
        long totalCS = 0;

        for (int i = 0; i < Network.size(); i++) {
            NaimiTrehelAlgo algo = (NaimiTrehelAlgo) Network.get(i).getProtocol(pid);
            totalRequests += algo.getNbRequestsSent();
            totalTokens   += algo.getNbTokensSent();
            totalCS       += algo.getNbCs();
        }

        double metrique1 = (totalCS > 0) ? (double) (totalRequests + totalTokens) / totalCS : 0.0;
        System.out.println("Total CS       = " + totalCS);
        System.out.println("Total Requests = " + totalRequests);
        System.out.println("Total Tokens   = " + totalTokens);
        System.out.println("Metrique 1 (messages / CS) = " + metrique1);
        return false;
    }
}