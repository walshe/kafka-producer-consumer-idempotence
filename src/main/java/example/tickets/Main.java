package example.tickets;

import example.tickets.demo.Demo;
import java.io.PrintStream;

public final class Main {

    private Main() {
    }

    public static void main(String[] args) {
        System.exit(run(Settings.local(), System.out));
    }

    /** Returns the exit status: 0 if every step had the expected result. */
    static int run(Settings settings, PrintStream out) {
        try (var demo = new Demo(settings, out)) {
            return demo.run() ? 0 : 1;
        } catch (InfrastructureException e) {
            out.println(e.getMessage());
            out.println("Is the infrastructure running? Start it with: docker compose up -d --wait");
            return 1;
        }
    }
}
