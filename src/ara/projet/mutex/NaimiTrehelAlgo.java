package ara.projet.mutex;

import static ara.util.Constantes.log;

import java.util.ArrayDeque;
import java.util.Queue;

import ara.projet.mutex.InternalEvent.TypeEvent;
import ara.util.Message;
import ara.util.MyRandom;
import peersim.config.Configuration;
import peersim.core.CommonState;
import peersim.core.Network;
import peersim.core.Node;
import peersim.edsim.EDProtocol;
import peersim.edsim.EDSimulator;
import peersim.transport.Transport;

public class NaimiTrehelAlgo implements EDProtocol {

	// Nom des arguments du fichiers de configuration
	private static final String PAR_TRANSPORT = "transport";
	private static final String PAR_TIME_CS = "timeCS";
	private static final String PAR_TIME_BETWEEN_CS = "timeBetweenCS";

	// constantes de l'algorithme
	public static final long initial_owner = 0L;
	public static final long nil = -2L;

	// tag des messages
	// public static final String REQUEST_TAG = "request";
	// public static final String TOKEN_TAG = "token";

	// etats possibles du noeud dans l'application
	public static enum State {
		tranquil, requesting, inCS
	}

	// paramètres de l'algorithme lus depuis le fichier de configuration
	protected final long timeCS;
	protected final long timeBetweenCS;
	protected final int transport_id;
	protected final int protocol_id;

	// variables d'état de l'application
	protected State state;
	protected Queue<Long> next;
	protected long last;
	protected int nb_cs = 0;// permet de compter le nombre de section critiques
							// exécutées par le noeud
	private long nbRequestsSent = 0;
	private long nbTokensSent = 0;

	// M2 : temps d'attente pour obtenir la SC (algorithme de Welford)
	private long requestStartTime = 0L;
	private boolean hasPendingRequest = false;
	private long waitCount = 0L;
	private double waitMean = 0.0;
	private double waitM2 = 0.0;
	private long waitMax = 0L;

	// M3 (requesting), M4 (U/T/N) et verification de surete (globaux)
	private static int currentInCS = 0;
	private static int currentRequesting = 0;
	private static boolean tokenInTransit = false;
	private static long lastGlobalStateChangeTime = 0L;
	private static long timeUtile = 0L;
	private static long timeTransit = 0L;
	private static long timeNonUtilise = 0L;
	private static double integralRequesting = 0.0;
	private static double integralRequestingSq = 0.0;
	private static int maxRequesting = 0;
	private static int maxConcurrentInCS = 0;
	private static long safetyViolations = 0L;
	private static long totalCsEntered = 0L;
	private static long counterViolations = 0L;

	public long getNbRequestsSent() { return nbRequestsSent; }
	public long getNbTokensSent()   { return nbTokensSent; }
	public int  getNbCs()           { return nb_cs; }
	public int  getGlobalCounter()  { return global_counter; }
	public long getTimeCS()         { return timeCS; }
	public long getTimeBetweenCS()  { return timeBetweenCS; }
	public State getState()         { return state; }

	public long   getWaitCount() { return waitCount; }
	public double getWaitMean()  { return waitMean; }
	public double getWaitM2()    { return waitM2; }
	public long   getWaitMax()   { return waitMax; }

	public static long   getTimeUtile()            { return timeUtile; }
	public static long   getTimeTransit()          { return timeTransit; }
	public static long   getTimeNonUtilise()       { return timeNonUtilise; }
	public static double getIntegralRequesting()   { return integralRequesting; }
	public static double getIntegralRequestingSq() { return integralRequestingSq; }
	public static int    getMaxRequesting()        { return maxRequesting; }
	public static int    getMaxConcurrentInCS()    { return maxConcurrentInCS; }
	public static long   getSafetyViolations()     { return safetyViolations; }
	public static long   getTotalCsEntered()       { return totalCsEntered; }
	public static long   getCounterViolations()    { return counterViolations; }

	public static void resetGlobalStats() {
		currentInCS = 0;
		currentRequesting = 0;
		tokenInTransit = false;
		lastGlobalStateChangeTime = 0L;
		timeUtile = 0L;
		timeTransit = 0L;
		timeNonUtilise = 0L;
		integralRequesting = 0.0;
		integralRequestingSq = 0.0;
		maxRequesting = 0;
		maxConcurrentInCS = 0;
		safetyViolations = 0L;
		totalCsEntered = 0L;
		counterViolations = 0L;
	}

	public static void finalizeGlobalStats(long endTime) {
		updateGlobalTimeStats(endTime);
	}

	private static void updateGlobalTimeStats(long now) {
		long dt = now - lastGlobalStateChangeTime;
		if (dt > 0) {
			if (currentInCS > 0) {
				timeUtile += dt;
			} else if (tokenInTransit) {
				timeTransit += dt;
			} else {
				timeNonUtilise += dt;
			}
			integralRequesting += (double) currentRequesting * dt;
			integralRequestingSq += (double) currentRequesting * currentRequesting * dt;
			if (currentRequesting > maxRequesting) {
				maxRequesting = currentRequesting;
			}
			lastGlobalStateChangeTime = now;
		}
	}

	private void recordWaitTime(long wait) {
		waitCount++;
		double delta = wait - waitMean;
		waitMean += delta / waitCount;
		double delta2 = wait - waitMean;
		waitM2 += delta * delta2;
		if (wait > waitMax) {
			waitMax = wait;
		}
	}

	protected int global_counter = 0; // compteur qui sera inclu dans le message
										// jeton, sa valeur est égale à la
										// dernière valeur connue
										// (i.e. depuis la dernière fois où le
										// noeud a vu passer le jeton)
										// ATTENTION, cette variable n'est pas
										// globale, elle est propre à chaque
										// noeud
										// mais ils ne peuvent
										// la modifier uniquement lorsqu'ils
										// possèdent le jeton

	protected int id_execution;// permet d'identifier l'id d'exécution,
								// incrémenté si l'application est
								// suspendue
								// (toujours constant dans cette classe mais
								// peut être incrémenté dans les sous-classes)

	public NaimiTrehelAlgo(String prefix) {
		String tmp[] = prefix.split("\\.");
		protocol_id = Configuration.lookupPid(tmp[tmp.length - 1]);

		transport_id = Configuration.getPid(prefix + "." + PAR_TRANSPORT);
		timeCS = Configuration.getLong(prefix + "." + PAR_TIME_CS);
		timeBetweenCS = Configuration.getLong(prefix + "." + PAR_TIME_BETWEEN_CS);

		resetGlobalStats();
	}

	public Object clone() {
		NaimiTrehelAlgo res = null;
		try {
			res = (NaimiTrehelAlgo) super.clone();
			res.nb_cs = 0;
			res.global_counter = 0;
			res.nbRequestsSent = 0;
			res.nbTokensSent = 0;
			res.requestStartTime = 0L;
			res.hasPendingRequest = false;
			res.waitCount = 0L;
			res.waitMean = 0.0;
			res.waitM2 = 0.0;
			res.waitMax = 0L;
			res.state = null;
		} catch (CloneNotSupportedException e) {
		} // never happens
		res.initialisation(CommonState.getNode());

		return res;
	}

	@Override
	public void processEvent(Node node, int pid, Object event) {
		if (protocol_id != pid) {
			throw new RuntimeException("Receive an event for wrong protocol");
		}

		if (event instanceof InternalEvent) {
			InternalEvent ev = (InternalEvent) event;
			if (ev.getDate() == id_execution) {
				switch (ev.getType()) {
				case release_cs:
					nb_cs++;
					this.releaseCS(node);
					break;
				case request_cs:
					this.requestCS(node);
					break;
				default:
					throw new RuntimeException("Receive unknown type event");
				}
			} else {
				log.warning(node.getID() + " : ignoring obsolete event " + ev);
			}
		} else if (event instanceof Message) {
			Message m = (Message) event;
			if (m instanceof RequestMessage) {
				RequestMessage rm = (RequestMessage) m;
				this.receive_request(node, m.getIdSrc(), rm.getRequester());
			} else if (m instanceof TokenMessage) {
				TokenMessage tm = (TokenMessage) m;
				this.receive_token(node, tm.getIdSrc(), tm.getNext(), tm.getCounter());
			} else {
				throw new RuntimeException("Receive unknown type Message");
			}

		} else {
			throw new RuntimeException("Receive unknown type event");
		}

	}

	/////////////////////////////////////////// METHODES DE
	/////////////////////////////////////////// L'ALGORITHME////////////////////////////////////////////
	private void executeCS(Node host) {
		log.info("Node " + host.getID() + " executing its CS num " + nb_cs + " : next= " + next.toString());
		global_counter++;
		totalCsEntered++;
		if (global_counter != totalCsEntered) {
			counterViolations++;
		}
		log.info("Node " + host.getID() + " global counter = " + global_counter);
	}

	private void initialisation(Node host) {
		changestate(host, State.tranquil);
		next = new ArrayDeque<Long>();
		if (host.getID() == initial_owner) {
			last = nil;
		} else {
			last = initial_owner;
		}

	}

	private void requestCS(Node host) {
		log.fine("Node " + host.getID() + " requestCS");
		changestate(host, State.requesting);
		if (last != nil) {
			Transport tr = (Transport) host.getProtocol(transport_id);
			Node dest = Network.get((int) last);
			tr.send(host, dest, new RequestMessage(host.getID(), dest.getID(), protocol_id, host.getID()), protocol_id);
			nbRequestsSent++;
			last = nil;
			return;// on simule un wait ici
		}
		changestate(host, State.inCS);
		// DEBUT CS
	}

	private void releaseCS(Node host) {
		log.fine("Node " + host.getID() + " releaseCS next=" + next);
		changestate(host, State.tranquil);
		if (!next.isEmpty()) {
			last = getLast(next);
			long next_holder = next.poll();// dequeue
			Transport tr = (Transport) host.getProtocol(transport_id);
			Node dest = Network.get((int) next_holder);
			log.fine("Node " + host.getID() + " send token( counter = " + global_counter + " next =" + next + ") to "
					+ dest.getID());
			tokenInTransit = true;
			tr.send(host, dest, new TokenMessage(host.getID(), dest.getID(), protocol_id, new ArrayDeque<Long>(next),
					global_counter), protocol_id);
			nbTokensSent++;
			next.clear();
		}
	}

	private void receive_request(Node host, long from, long requester) {
		log.fine("Node " + host.getID() + " receive request message from Node " + from + " for Node " + requester);
		Transport tr = (Transport) host.getProtocol(transport_id);
		if (last == nil) {
			if (state != State.tranquil) {
				next.add(requester);

			} else {
				Node dest = Network.get((int) requester);
				log.fine("Node " + host.getID() + " send token( counter = " + global_counter + " next =" + next
						+ ") to " + dest.getID() + " (no need)");
				updateGlobalTimeStats(CommonState.getTime());
				tokenInTransit = true;
				tr.send(host, dest, new TokenMessage(host.getID(), dest.getID(), protocol_id, new ArrayDeque<Long>(),
						global_counter), protocol_id);
				nbTokensSent++;
				last = requester;
			}
		} else {
			Node dest = Network.get((int) last);
			tr.send(host, dest, new RequestMessage(host.getID(), dest.getID(), protocol_id, requester), protocol_id);
			nbRequestsSent++;
			last = requester;
		}
	}

	private void receive_token(Node host, long from, Queue<Long> remote_queue, int counter) {
		log.fine("Node " + host.getID() + " receive token message (" + remote_queue.toString() + ", counter = "
				+ counter + ") from Node " + from + " next =" + next.toString());
		global_counter = counter;
		remote_queue.addAll(next);
		next = remote_queue;
		changestate(host, State.inCS);
		tokenInTransit = false;

	}

	/////////////////////////////////////////// METHODES
	/////////////////////////////////////////// UTILITAIRES////////////////////////////////////////////
	protected void changestate(Node host, State s) {
		long now = CommonState.getTime();
		updateGlobalTimeStats(now);

		State oldState = this.state;
		if (oldState == State.inCS) {
			currentInCS--;
		} else if (oldState == State.requesting) {
			currentRequesting--;
		}

		this.state = s;

		if (s == State.inCS) {
			currentInCS++;
			if (currentInCS > maxConcurrentInCS) {
				maxConcurrentInCS = currentInCS;
			}
			if (currentInCS > 1) {
				safetyViolations++;
			}
			if (hasPendingRequest) {
				recordWaitTime(now - requestStartTime);
				hasPendingRequest = false;
			}
		} else if (s == State.requesting) {
			currentRequesting++;
			requestStartTime = now;
			hasPendingRequest = true;
		} else if (s == State.tranquil) {
			hasPendingRequest = false;
		}

		switch (this.state) {
		case inCS:
			executeCS(host);
			schedule_release(host);
			break;
		case tranquil:
			schedule_request(host);
			break;
		default:
		}
	}

	private static long getLast(Queue<Long> q) {
		Object tmp[] = q.toArray();
		return (Long) tmp[tmp.length - 1];
	}

	private void 	schedule_release(Node host) {
		long res = MyRandom.nextLong(timeCS, 0.1);
		EDSimulator.add(res, new InternalEvent(TypeEvent.release_cs, id_execution), host, protocol_id);

	}

	private void schedule_request(Node host) {
		long res = MyRandom.nextLong(timeBetweenCS, 0.1);
		EDSimulator.add(res, new InternalEvent(TypeEvent.request_cs, id_execution), host, protocol_id);
	}

	////////////////////////////////////////// classe des messages
	////////////////////////////////////////// /////////////////////////////////////

	public static class RequestMessage extends Message {

		private final long requester;

		public RequestMessage(long idsrc, long iddest, int pid, long initiator) {
			super(idsrc, iddest, pid);
			this.requester = initiator;
		}

		public long getRequester() {
			return requester;
		}

	}

	public static class TokenMessage extends Message {

		private final int counter;
		private final Queue<Long> next;

		public TokenMessage(long idsrc, long iddest, int pid, Queue<Long> next, int counter) {
			super(idsrc, iddest, pid);
			this.counter = counter;
			this.next = next;
		}

		public int getCounter() {
			return counter;
		}

		public Queue<Long> getNext() {
			return new ArrayDeque<Long>(next);
		}

		@Override
		public String toString() {
			return "TokenMessage( from=" + getIdSrc() + ", to = " + getIdDest() + "  counter = " + getCounter()
					+ " next = " + getNext() + ")";
		}

	}

}
