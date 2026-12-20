import java.io.IOException;
import java.util.Arrays;

/**
 * Command-line driver for the gRosSo reference implementation (Tonon and Vandin, ICDM 2020 / KAIS 2022;
 * https://github.com/VandinLab/gRosSo). The released classes EP, DP and SP take their parameters from
 * constants in their main methods; this driver passes them as arguments instead and calls the authors'
 * executeThetaAll methods unchanged. Compiled together with the authors' sources (default package).
 *
 * Usage: java -cp fastutil.jar:build GrossoRun MODE DELTA EPS_OR_ALPHA THETA OUT DATASET1 DATASET2 [...]
 *   MODE = EP (emerging), DP (descending) or SP (stable); EPS_OR_ALPHA = epsilon for EP/DP, alpha for SP.
 */
public class GrossoRun {
    public static void main(String[] args) throws IOException {
        if (args.length < 7) {
            System.err.println("usage: GrossoRun EP|DP|SP delta eps_or_alpha theta out dataset1 dataset2 [...]");
            System.exit(2);
        }
        String mode = args[0];
        double delta = Double.parseDouble(args[1]);
        double param = Double.parseDouble(args[2]);
        double theta = Double.parseDouble(args[3]);
        String out = args[4];
        String[] datasets = Arrays.copyOfRange(args, 5, args.length);
        long t0 = System.nanoTime();
        switch (mode) {
            case "EP": new EP(datasets).executeThetaAll(delta, param, theta, out); break;
            case "DP": new DP(datasets).executeThetaAll(delta, param, theta, out); break;
            case "SP": new SP(datasets).executeThetaAll(delta, param, theta, out); break;
            default: System.err.println("unknown mode " + mode); System.exit(2);
        }
        System.out.printf("GROSSO %s done in %.3f s%n", mode, (System.nanoTime() - t0) / 1e9);
    }
}
