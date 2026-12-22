import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;

public class MultiReference {
  public static void main(String[] args) throws Exception {
    String firstMode = args[1];
    var env = StreamExecutionEnvironment.createLocalEnvironment(1);
    env.setParallelism(1);
    var input = env.fromData(Files.readAllLines(Path.of(args[0])), Types.STRING)
      .assignTimestampsAndWatermarks(WatermarkStrategy.<String>noWatermarks()
        .withTimestampAssigner((s, ignored) -> Long.parseLong(Reference.fields(s)[0])*100 + Long.parseLong(Reference.fields(s)[1])));
    DataStream<String> all = null;
    for (String secondMode : List.of("optional", "range", "loop", "greedy", "strict", "any")) {
      if (firstMode.equals("greedy") && secondMode.equals("optional")) continue;
      for (String skip : List.of("none", "next", "past", "first", "last", "start")) {
        var start = Pattern.<String>begin("start", RepeatReference.strategy(skip, "middle")).where(new Reference.Start());
        var middle = VariableReference.quantify(start.followedByAny("middle").where(new VariableReference.B()), firstMode);
        var end = VariableReference.quantify(middle.followedBy("end").where(new VariableReference.B()), secondMode);
        end.within(Duration.ofMillis(20));
        var branch = CEP.pattern(input.keyBy(s -> Reference.fields(s)[0]), end)
          .select(new VariableReference.Select(firstMode + "/" + secondMode + "/" + skip), Types.STRING);
        all = all == null ? branch : all.union(branch);
      }
    }
    try (CloseableIterator<String> results = all.executeAndCollect()) {
      while (results.hasNext()) System.out.println("REF|" + results.next());
    }
  }
}
