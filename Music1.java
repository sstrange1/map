import java.io.IOException;
import java.util.HashSet;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class Music1 {

    // Mapper Class
    public static class MusicMapper
            extends Mapper<Object, Text, Text, Text> {

        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString();

            // Skip header
            if (line.startsWith("UserId"))
                return;

            String[] fields = line.split(",");

            if (fields.length == 5) {

                String userId = fields[0];
                String trackId = fields[1];
                String shared = fields[2];

                context.write(
                        new Text(trackId),
                        new Text(userId + ":" + shared)
                );
            }
        }
    }

    // Reducer Class
    public static class MusicReducer
            extends Reducer<Text, Text, Text, Text> {

        public void reduce(Text key, Iterable<Text> values,
                           Context context)
                throws IOException, InterruptedException {

            HashSet<String> uniqueUsers =
                    new HashSet<String>();

            int shareCount = 0;

            for (Text val : values) {

                String[] data =
                        val.toString().split(":");

                String userId = data[0];
                int shared =
                        Integer.parseInt(data[1]);

                uniqueUsers.add(userId);

                if (shared == 1) {
                    shareCount++;
                }
            }

            String result =
                    "UniqueListeners="
                    + uniqueUsers.size()
                    + ", SharedCount="
                    + shareCount;

            context.write(key,
                    new Text(result));
        }
    }

    // Driver Class
    public static void main(String[] args)
            throws Exception {

        Configuration conf =
                new Configuration();

        Job job = Job.getInstance(conf,
                "Music Dataset Analysis");

        job.setJarByClass(Music1.class);

        job.setMapperClass(MusicMapper.class);
        job.setReducerClass(MusicReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job,
                new Path(args[0]));

        FileOutputFormat.setOutputPath(job,
                new Path(args[1]));

        System.exit(
                job.waitForCompletion(true)
                ? 0 : 1);
    }
}