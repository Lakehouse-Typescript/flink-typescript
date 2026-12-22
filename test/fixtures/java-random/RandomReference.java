import java.util.Arrays;
import java.util.Random;

public class RandomReference {
  public static void main(String[] args) {
    long[] seeds = {0, 42, -1, Integer.MIN_VALUE, Integer.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE};
    int[] bounds = {1, 2, 3, 1024, 1073741825, Integer.MAX_VALUE};
    System.out.println("[");
    for (int i = 0; i < seeds.length; i++) {
      long seed = seeds[i];
      Random random = new Random(seed);
      double[] doubles = new double[8];
      for (int j = 0; j < doubles.length; j++) doubles[j] = random.nextDouble();
      System.out.print("  {\"seed\":\"" + seed + "\",\"doubles\":" + Arrays.toString(doubles) + ",\"integers\":{");
      for (int j = 0; j < bounds.length; j++) {
        int bound = bounds[j];
        random = new Random(seed);
        int[] integers = new int[8];
        for (int k = 0; k < integers.length; k++) integers[k] = random.nextInt(bound);
        System.out.print((j == 0 ? "" : ",") + "\"" + bound + "\":" + Arrays.toString(integers));
      }
      System.out.println("}}" + (i == seeds.length - 1 ? "" : ","));
    }
    System.out.println("]");
  }
}
