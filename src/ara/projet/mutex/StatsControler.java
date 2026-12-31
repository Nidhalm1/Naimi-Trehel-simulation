package ara.projet.mutex;

import java.util.Locale;

import peersim.config.Configuration;
import peersim.core.CommonState;
import peersim.core.Control;
import peersim.core.Network;

public class StatsControler implements Control {

    private static final String PAR_PROTO = "protocol";
    private static final String PAR_HEADER = "header";

    public static final String CSV_HEADER =
            "N,seed,endtime,alpha,gamma,beta,rho,"
            + "total_cs,total_requests,total_tokens,"
            + "m1_msg_per_cs,"
            + "m2_req_node_mean,m2_req_node_std,m2_req_node_min,m2_req_node_max,"
            + "m3_wait_mean,m3_wait_std,m3_wait_max,"
            + "queue_req_mean,queue_req_std,queue_req_max,"
            + "m4_pct_U,m4_pct_T,m4_pct_N,"
            + "safety_violations,counter_violations,safety_ok";

    private final int pid;
    private final boolean printHeader;
    private final double gamma;

    public StatsControler(String prefix) {
        pid = Configuration.getPid(prefix + "." + PAR_PROTO);
        printHeader = Configuration.getBoolean(prefix + "." + PAR_HEADER, false);

        String protoName = Configuration.getString(prefix + "." + PAR_PROTO);
        String trName = Configuration.getString("protocol." + protoName + ".transport", "");
        while (!trName.isEmpty()
                && !Configuration.contains("protocol." + trName + ".mindelay")
                && Configuration.contains("protocol." + trName + ".transport")) {
            trName = Configuration.getString("protocol." + trName + ".transport");
        }
        long minDelay = Configuration.getLong("protocol." + trName + ".mindelay", 0L);
        long maxDelay = Configuration.getLong("protocol." + trName + ".maxdelay", minDelay);
        gamma = (minDelay + maxDelay) / 2.0;
    }

    @Override
    public boolean execute() {
        long endTime = (CommonState.getPhase() == CommonState.POST_SIMULATION)
                ? Math.max(CommonState.getEndTime(), CommonState.getTime())
                : CommonState.getTime();
        NaimiTrehelAlgo.finalizeGlobalStats(endTime);

        int n = Network.size();
        long seed = Configuration.getLong("random.seed", -1L);

        long totalRequests = 0L;
        long totalTokens = 0L;
        long totalCS = 0L;
        long[] reqPerNode = new long[n];

        // M3 : fusion exacte (algorithme de Chan) des statistiques Welford par noeud
        long totalWaitCount = 0L;
        double waitMean = 0.0;
        double waitM2 = 0.0;
        long waitMax = 0L;

        int maxGlobalCounter = 0;
        long alpha = 0L;
        long beta = 0L;

        for (int i = 0; i < n; i++) {
            NaimiTrehelAlgo algo = (NaimiTrehelAlgo) Network.get(i).getProtocol(pid);
            if (i == 0) {
                alpha = algo.getTimeCS();
                beta = algo.getTimeBetweenCS();
            }

            reqPerNode[i] = algo.getNbRequestsSent();
            totalRequests += reqPerNode[i];
            totalTokens   += algo.getNbTokensSent();
            totalCS       += algo.getNbCs();

            if (algo.getGlobalCounter() > maxGlobalCounter) {
                maxGlobalCounter = algo.getGlobalCounter();
            }

            long nB = algo.getWaitCount();
            if (nB > 0) {
                double meanB = algo.getWaitMean();
                double m2B = algo.getWaitM2();
                if (totalWaitCount == 0) {
                    totalWaitCount = nB;
                    waitMean = meanB;
                    waitM2 = m2B;
                } else {
                    long nA = totalWaitCount;
                    long combinedN = nA + nB;
                    double delta = meanB - waitMean;
                    waitMean += delta * ((double) nB / combinedN);
                    waitM2 += m2B + delta * delta * ((double) nA * nB / combinedN);
                    totalWaitCount = combinedN;
                }
            }
            if (algo.getWaitMax() > waitMax) {
                waitMax = algo.getWaitMax();
            }
        }

        double rho = (beta > 0) ? (alpha + gamma) / beta : 0.0;

        // M1 : nombre moyen de messages applicatifs par section critique
        double m1MsgPerCS = (totalCS > 0) ? (double) (totalRequests + totalTokens) / totalCS : 0.0;

        // M2 : nombre de messages Request envoyes par noeud (equite entre les N noeuds)
        double m2ReqNodeMean = (n > 0) ? (double) totalRequests / n : 0.0;
        double sumSq = 0.0;
        long m2ReqNodeMin = (n > 0) ? Long.MAX_VALUE : 0L;
        long m2ReqNodeMax = 0L;
        for (int i = 0; i < n; i++) {
            double d = reqPerNode[i] - m2ReqNodeMean;
            sumSq += d * d;
            if (reqPerNode[i] < m2ReqNodeMin) m2ReqNodeMin = reqPerNode[i];
            if (reqPerNode[i] > m2ReqNodeMax) m2ReqNodeMax = reqPerNode[i];
        }
        double m2ReqNodeStd = (n > 1) ? Math.sqrt(sumSq / (n - 1)) : 0.0;

        // M3 : ecart-type du temps d'attente
        double waitStd = (totalWaitCount > 1) ? Math.sqrt(waitM2 / (totalWaitCount - 1)) : 0.0;

        // File d'attente : nombre moyen (pondere par le temps) de noeuds en etat requesting
        long timeU = NaimiTrehelAlgo.getTimeUtile();
        long timeT = NaimiTrehelAlgo.getTimeTransit();
        long timeN = NaimiTrehelAlgo.getTimeNonUtilise();
        long totalTime = timeU + timeT + timeN;

        double queueReqMean = (totalTime > 0) ? NaimiTrehelAlgo.getIntegralRequesting() / totalTime : 0.0;
        double queueReqVar = (totalTime > 0)
                ? Math.max(0.0, (NaimiTrehelAlgo.getIntegralRequestingSq() / totalTime) - queueReqMean * queueReqMean)
                : 0.0;
        double queueReqStd = Math.sqrt(queueReqVar);
        int queueReqMax = NaimiTrehelAlgo.getMaxRequesting();

        // M4 : repartition du temps global en % Utile / Transit / Non-utilise
        double m4PctU = (totalTime > 0) ? (100.0 * timeU / totalTime) : 0.0;
        double m4PctT = (totalTime > 0) ? (100.0 * timeT / totalTime) : 0.0;
        double m4PctN = (totalTime > 0) ? (100.0 * timeN / totalTime) : 0.0;

        // Verification de surete : au plus 1 noeud en SC et compteur global strictement monotone
        long safetyViolations = NaimiTrehelAlgo.getSafetyViolations();
        long counterViolations = NaimiTrehelAlgo.getCounterViolations();
        boolean safetyOk = (safetyViolations == 0)
                && (counterViolations == 0)
                && (NaimiTrehelAlgo.getMaxConcurrentInCS() <= 1)
                && (maxGlobalCounter == NaimiTrehelAlgo.getTotalCsEntered());

        if (printHeader) {
            System.out.println(CSV_HEADER);
        }

        System.out.printf(
                Locale.US,
                "%d,%d,%d,%d,%.1f,%d,%.6f,%d,%d,%d,%.4f,%.2f,%.2f,%d,%d,%.2f,%.2f,%d,%.4f,%.4f,%d,%.4f,%.4f,%.4f,%d,%d,%b%n",
                n, seed, endTime, alpha, gamma, beta, rho,
                totalCS, totalRequests, totalTokens,
                m1MsgPerCS,
                m2ReqNodeMean, m2ReqNodeStd, m2ReqNodeMin, m2ReqNodeMax,
                waitMean, waitStd, waitMax,
                queueReqMean, queueReqStd, queueReqMax,
                m4PctU, m4PctT, m4PctN,
                safetyViolations, counterViolations, safetyOk);

        NaimiTrehelAlgo.resetGlobalStats();

        return false;
    }
}
