import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.stream.Collectors;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.PatternSelectFunction;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;
import org.apache.flink.cep.pattern.conditions.IterativeCondition;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;

public class NegativeReference {
  static class Kind extends SimpleCondition<String> {
    final String kind;
    Kind(String kind) { this.kind = kind; }
    public boolean filter(String s) { return Reference.fields(s)[2].equals(kind); }
  }
  static class GroupN extends IterativeCondition<String> {
    public boolean filter(String s, Context<String> ctx) throws Exception {
      if (!Reference.fields(s)[2].equals("n")) return false;
      String first = ctx.getEventsForPattern("start").iterator().next();
      return Reference.fields(s)[3].equals(Reference.fields(first)[3]);
    }
  }
  static class Select implements PatternSelectFunction<String,String> {
    final String label;
    Select(String label) { this.label = label; }
    public String select(Map<String,List<String>> match) {
      var parts = new ArrayList<String>();
      String first = match.get("start").get(0);
      for (String name : List.of("start", "middle", "end")) if (match.containsKey(name))
        parts.add(name + "=" + match.get(name).stream().map(s -> Reference.fields(s)[1]).collect(Collectors.joining(",")));
      return label + "|" + Reference.fields(first)[0] + "|" + String.join(";", parts);
    }
  }
  static Pattern<String,?> build(String shape, String skip) {
    boolean tail = shape.endsWith("tail");
    var start = Pattern.<String>begin("start", Reference.strategy(skip.equals("first") || skip.equals("last") ? (tail ? "start" : skip) : skip)).where(new Kind("a"));
    var n = new Kind("n");
    var b = new Kind("b");
    return switch(shape) {
      case "nx-next" -> start.notNext("no").where(n).next("end").where(b);
      case "nx-follow" -> start.notNext("no").where(n).followedBy("end").where(b);
      case "nx-any" -> start.notNext("no").where(n).followedByAny("end").where(b);
      case "nf-next" -> start.notFollowedBy("no").where(n).next("end").where(b);
      case "nf-follow" -> start.notFollowedBy("no").where(n).followedBy("end").where(b);
      case "nf-any" -> start.notFollowedBy("no").where(n).followedByAny("end").where(b);
      case "nx-tail" -> start.notNext("no").where(n);
      case "nf-tail" -> start.notFollowedBy("no").where(n);
      case "nf-opt" -> start.notFollowedBy("no").where(n).followedByAny("middle").where(b).optional().followedByAny("end").where(b);
      case "nf-opt-next" -> start.notFollowedBy("no").where(n).followedByAny("middle").where(b).optional().next("end").where(b);
      case "nf-opt-tail" -> start.notFollowedBy("no").where(n).followedByAny("end").where(b).optional();
      case "nx-nf" -> start.notNext("no").where(n).notFollowedBy("no2").where(n).followedByAny("end").where(b);
      case "nf-nx" -> start.notFollowedBy("no").where(n).notNext("no2").where(n).followedByAny("end").where(b);
      case "nf-nf" -> start.notFollowedBy("no").where(n).notFollowedBy("no2").where(new Kind("a")).followedByAny("end").where(b);
      case "nf-overlap" -> start.notFollowedBy("no").where(b).followedByAny("end").where(b);
      case "nx-overlap" -> start.notNext("no").where(b).followedByAny("end").where(b);
      case "nf-context" -> start.notFollowedBy("no").where(new GroupN()).followedByAny("end").where(b);
      case "nx-context" -> start.notNext("no").where(new GroupN()).followedByAny("end").where(b);
      case "mid-nf" -> start.followedByAny("middle").where(b).notFollowedBy("no").where(n).followedByAny("end").where(b);
      case "mid-nx" -> start.followedByAny("middle").where(b).notNext("no").where(n).followedByAny("end").where(b);
      case "loop-nf" -> start.followedByAny("middle").where(b).oneOrMore().notFollowedBy("no").where(n).followedByAny("end").where(b);
      case "loop-nx" -> start.followedByAny("middle").where(b).oneOrMore().notNext("no").where(n).followedByAny("end").where(b);
      case "loop-nf-tail" -> start.followedByAny("middle").where(b).oneOrMore().notFollowedBy("no").where(n);
      case "loop-nx-tail" -> start.followedByAny("middle").where(b).oneOrMore().notNext("no").where(n);
      case "loop-nf-overlap" -> start.followedByAny("middle").where(b).oneOrMore().notFollowedBy("no").where(b).followedByAny("end").where(b);
      case "loop-nx-overlap" -> start.followedByAny("middle").where(b).oneOrMore().notNext("no").where(b).followedByAny("end").where(b);
      case "loop-nf-greedy" -> start.followedByAny("middle").where(b).oneOrMore().greedy().notFollowedBy("no").where(n).followedByAny("end").where(b);
      case "loop-nx-greedy" -> start.followedByAny("middle").where(b).oneOrMore().greedy().notNext("no").where(n).followedByAny("end").where(b);
      case "nx-opt-tail" -> start.notNext("no").where(n).followedByAny("end").where(b).optional();
      case "nx-opt" -> start.notNext("no").where(n).followedByAny("middle").where(b).optional().followedByAny("end").where(b);
      case "nx-opt-next" -> start.notNext("no").where(n).followedByAny("middle").where(b).optional().next("end").where(b);
      case "nf-opt-loop" -> start.notFollowedBy("no").where(n).followedByAny("middle").where(b).oneOrMore().optional().followedByAny("end").where(b);
      case "nf-loop" -> start.notFollowedBy("no").where(n).followedByAny("middle").where(b).oneOrMore().followedByAny("end").where(b);
      case "nf-overlap-mid" -> start.notFollowedBy("no").where(b).followedByAny("middle").where(b).followedByAny("end").where(b);
      case "nf-overlap-opt" -> start.notFollowedBy("no").where(b).followedByAny("middle").where(b).optional().followedByAny("end").where(b);
      case "nf-repeat-tail" -> start.followedByAny("middle").where(b).times(1,3).notFollowedBy("no").where(n);
      case "nf-repeat-min-tail" -> start.followedByAny("middle").where(b).times(2,4).notFollowedBy("no").where(n);
      case "nf-repeat-exact-tail" -> start.followedByAny("middle").where(b).times(3).notFollowedBy("no").where(n);
      case "nf-repeat-any-tail" -> start.followedByAny("middle").where(b).times(2,4).allowCombinations().notFollowedBy("no").where(n);
      case "nf-repeat-strict-tail" -> start.followedByAny("middle").where(b).times(2,4).consecutive().notFollowedBy("no").where(n);
      case "nf-repeat-loop-tail" -> start.followedByAny("middle").where(b).timesOrMore(2).notFollowedBy("no").where(n);
      case "nx-repeat-tail" -> start.followedByAny("middle").where(b).times(1,3).notNext("no").where(n);
      case "nf-repeat-mid" -> start.followedByAny("middle").where(b).times(2,4).notFollowedBy("no").where(n).followedByAny("end").where(b);
      case "nx-repeat-mid" -> start.followedByAny("middle").where(b).times(2,4).notNext("no").where(n).followedByAny("end").where(b);
      case "nf-repeat-greedy-tail" -> start.followedByAny("middle").where(b).times(2,4).greedy().notFollowedBy("no").where(n);
      case "nf-nf-tail" -> start.notFollowedBy("no").where(n).notFollowedBy("no2").where(new Kind("a"));
      case "nx-nx-tail" -> start.notNext("no").where(n).notNext("no2").where(new Kind("a"));
      case "nf-nx-tail" -> start.notFollowedBy("no").where(n).notNext("no2").where(new Kind("a"));
      case "nx-nf-tail" -> start.notNext("no").where(n).notFollowedBy("no2").where(new Kind("a"));
      case "start-nf-tail" -> start.oneOrMore().notFollowedBy("no").where(n);
      case "start-nx-tail" -> start.oneOrMore().notNext("no").where(n);
      default -> throw new IllegalArgumentException(shape);
    };
  }
  public static void main(String[] args) throws Exception {
    var env = StreamExecutionEnvironment.createLocalEnvironment(1);
    env.setParallelism(1);
    var input = env.fromData(Files.readAllLines(Path.of(args[0])), Types.STRING)
      .assignTimestampsAndWatermarks(WatermarkStrategy.<String>noWatermarks()
        .withTimestampAssigner((s, ignored) -> Long.parseLong(Reference.fields(s)[0])*100 + Long.parseLong(Reference.fields(s)[1])));
    DataStream<String> all = null;
    for (String shape : args[1].split(",")) for (String skip : List.of("none", "next", "past", "first", "last", "start")) {
      var pattern = build(shape, skip).within(Duration.ofMillis(20));
      var branch = CEP.pattern(input.keyBy(s -> Reference.fields(s)[0]), pattern)
        .select(new Select(shape + "/" + skip), Types.STRING);
      all = all == null ? branch : all.union(branch);
    }
    try (CloseableIterator<String> results = all.executeAndCollect()) {
      while (results.hasNext()) System.out.println("REF|" + results.next());
    }
  }
}
