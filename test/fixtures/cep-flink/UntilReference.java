import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;

public class UntilReference {
  static class B extends SimpleCondition<String> {
    public boolean filter(String s) { return Reference.fields(s)[2].equals("b"); }
  }
  static class Stop extends SimpleCondition<String> {
    final String kind;
    Stop(String kind) { this.kind = kind; }
    public boolean filter(String s) { return Reference.fields(s)[2].equals(kind); }
  }
  static Pattern<String,String> loop(Pattern<String,String> p, String mode, String stop) {
    var loop = p.oneOrMore().until(new Stop(stop));
    return switch (mode) {
      case "greedy" -> loop.greedy();
      case "strict" -> loop.consecutive();
      case "any" -> loop.allowCombinations();
      default -> loop;
    };
  }
  public static void main(String[] args) throws Exception {
    String shape = args[1];
    var env = StreamExecutionEnvironment.createLocalEnvironment(1);
    env.setParallelism(1);
    var input = env.fromData(Files.readAllLines(Path.of(args[0])), Types.STRING)
      .assignTimestampsAndWatermarks(WatermarkStrategy.<String>noWatermarks()
        .withTimestampAssigner((s, ignored) -> Long.parseLong(Reference.fields(s)[0])*100 + Long.parseLong(Reference.fields(s)[1])));
    DataStream<String> all = null;
    for (String mode : List.of("loop", "greedy", "strict", "any")) {
      for (String stop : List.of("n", "b")) {
        for (String skip : List.of("none", "next", "past", "first", "last", "start")) {
          String repeated = shape.equals("first") ? "start" : shape.equals("last") ? "end" : "middle";
          var first = Pattern.<String>begin("start", RepeatReference.strategy(skip, repeated)).where(new Reference.Start());
          Pattern<String,?> pattern;
          if (shape.equals("first")) {
            loop(first, mode, stop);
            pattern = first.followedByAny("end").where(new B());
          } else if (shape.equals("last")) {
            pattern = loop(first.followedBy("end").where(new B()), mode, stop);
          } else {
            var middle = loop(first.followedByAny("middle").where(new B()), mode, stop);
            pattern = middle.followedBy("end").where(new B());
          }
          pattern.within(Duration.ofMillis(20));
          var branch = CEP.pattern(input.keyBy(s -> Reference.fields(s)[0]), pattern)
            .select(new VariableReference.Select(shape + "/" + mode + "/" + stop + "/" + skip), Types.STRING);
          all = all == null ? branch : all.union(branch);
        }
      }
    }
    try (CloseableIterator<String> results = all.executeAndCollect()) {
      while (results.hasNext()) System.out.println("REF|" + results.next());
    }
  }
}
