import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.PatternSelectFunction;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;
import org.apache.flink.cep.pattern.conditions.IterativeCondition;
import org.apache.flink.cep.nfa.aftermatch.AfterMatchSkipStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;

public class Reference {
  static String[] fields(String s) { return s.split(":"); }
  static class Start extends SimpleCondition<String> {
    public boolean filter(String s) { return fields(s)[2].equals("a"); }
  }
  static class End extends IterativeCondition<String> {
    public boolean filter(String s, Context<String> ctx) throws Exception {
      if (!fields(s)[2].equals("b")) return false;
      String first = ctx.getEventsForPattern("start").iterator().next();
      return fields(s)[3].equals(fields(first)[3]);
    }
  }
  static class Select implements PatternSelectFunction<String,String> {
    final String label;
    Select(String label) { this.label = label; }
    public String select(Map<String,List<String>> match) {
      String a = match.get("start").get(0), b = match.get("end").get(0);
      return label + "|" + fields(a)[0] + "|" + fields(a)[1] + "," + fields(b)[1];
    }
  }
  static AfterMatchSkipStrategy strategy(String s) {
    return switch(s) {
      case "none" -> AfterMatchSkipStrategy.noSkip();
      case "next" -> AfterMatchSkipStrategy.skipToNext();
      case "past" -> AfterMatchSkipStrategy.skipPastLastEvent();
      case "first" -> AfterMatchSkipStrategy.skipToFirst("end");
      case "last" -> AfterMatchSkipStrategy.skipToLast("end");
      case "start" -> AfterMatchSkipStrategy.skipToFirst("start");
      default -> throw new IllegalArgumentException(s);
    };
  }
  public static void main(String[] args) throws Exception {
    var env = StreamExecutionEnvironment.createLocalEnvironment(1);
    env.setParallelism(1);
    var input = env.fromData(Files.readAllLines(Path.of(args[0])), Types.STRING)
      .assignTimestampsAndWatermarks(WatermarkStrategy.<String>noWatermarks()
        .withTimestampAssigner((s, ignored) -> Long.parseLong(fields(s)[0])*100 + Long.parseLong(fields(s)[1])));
    DataStream<String> all = null;
    for (String mode : List.of("next", "followed", "any")) {
      for (String skip : List.of("none", "next", "past", "first", "last", "start")) {
        var first = Pattern.<String>begin("start", strategy(skip)).where(new Start());
        var second = switch(mode) {
          case "next" -> first.next("end");
          case "followed" -> first.followedBy("end");
          default -> first.followedByAny("end");
        };
        var pattern = second.where(new End()).within(Duration.ofMillis(20));
        var branch = CEP.pattern(input.keyBy(s -> fields(s)[0]), pattern)
          .select(new Select(mode + "/" + skip), Types.STRING);
        all = all == null ? branch : all.union(branch);
      }
    }
    try (CloseableIterator<String> results = all.executeAndCollect()) {
      while (results.hasNext()) System.out.println("REF|" + results.next());
    }
  }
}
