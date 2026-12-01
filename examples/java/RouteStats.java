import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.regex.Pattern;

import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapreduce.Counters;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.TaskCounter;
import org.apache.hadoop.mapreduce.TypeConverter;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/** Count requests and HTTP 5xx responses for each normalized route. */
public class RouteStats extends Configured implements Tool {
    enum InputCounter { SPLITS_READ, BAD_RECORDS }

    public static class Counts implements Writable {
        private long requests;
        private long serverErrors;

        public Counts() {} // Hadoop creates an empty value before calling readFields.

        Counts(long requests, long serverErrors) {
            this.requests = requests;
            this.serverErrors = serverErrors;
        }

        void add(Counts other) {
            requests += other.requests;
            serverErrors += other.serverErrors;
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeLong(requests);
            out.writeLong(serverErrors);
        }

        @Override
        public void readFields(DataInput in) throws IOException {
            requests = in.readLong();
            serverErrors = in.readLong();
        }

        @Override
        public String toString() {
            return requests + "\t" + serverErrors;
        }
    }

    public static class ParseRequests extends Mapper<LongWritable, Text, Text, Counts> {
        private static final Pattern STATUS = Pattern.compile("[1-5][0-9]{2}");
        private final Text route = new Text();

        @Override
        protected void setup(Context context) {
            context.getCounter(InputCounter.SPLITS_READ).increment(1);
        }

        @Override
        protected void map(LongWritable offset, Text value, Context context)
                throws IOException, InterruptedException {
            String[] fields = value.toString().split("\t", -1);
            if (fields.length != 2 || !fields[0].startsWith("/") || !STATUS.matcher(fields[1]).matches()) {
                context.getCounter(InputCounter.BAD_RECORDS).increment(1);
                return;
            }
            route.set(fields[0]);
            context.write(route, new Counts(1, fields[1].startsWith("5") ? 1 : 0));
        }
    }

    public static class SumCounts extends Reducer<Text, Counts, Text, Counts> {
        @Override
        protected void reduce(Text route, Iterable<Counts> values, Context context)
                throws IOException, InterruptedException {
            Counts total = new Counts();
            for (Counts value : values) {
                total.add(value);
            }
            context.write(route, total);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: RouteStats [generic options] <input> <new-output>");
            return 2;
        }
        Job job = Job.getInstance(getConf(), "HTTP route statistics");
        job.setJarByClass(RouteStats.class);
        job.setInputFormatClass(TextInputFormat.class);
        job.setMapperClass(ParseRequests.class);
        if (getConf().getBoolean("route.stats.combine", true)) {
            job.setCombinerClass(SumCounts.class);
        }
        job.setReducerClass(SumCounts.class);
        job.setNumReduceTasks(2);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Counts.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        job.submit();
        System.out.println("JOB_ID=" + job.getJobID());
        if ("yarn".equals(getConf().get("mapreduce.framework.name"))) {
            System.out.println("APPLICATION_ID=" + TypeConverter.toYarn(job.getJobID()).getAppId());
        }
        if (!job.waitForCompletion(true)) {
            return 1;
        }
        Counters counters = job.getCounters();
        for (InputCounter counter : InputCounter.values()) {
            System.out.println(counter + "=" + counters.findCounter(counter).getValue());
        }
        TaskCounter[] stages = {
            TaskCounter.MAP_INPUT_RECORDS, TaskCounter.MAP_OUTPUT_RECORDS,
            TaskCounter.COMBINE_INPUT_RECORDS, TaskCounter.COMBINE_OUTPUT_RECORDS,
            TaskCounter.REDUCE_INPUT_RECORDS, TaskCounter.REDUCE_INPUT_GROUPS,
            TaskCounter.REDUCE_OUTPUT_RECORDS
        };
        for (TaskCounter counter : stages) {
            System.out.println(counter + "=" + counters.findCounter(counter).getValue());
        }
        return 0;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new RouteStats(), args));
    }
}
