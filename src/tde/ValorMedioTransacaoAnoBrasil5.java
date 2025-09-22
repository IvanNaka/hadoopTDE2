package tde;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.GenericOptionsParser;
import org.apache.log4j.BasicConfigurator;
import tde.Writables.MediaTransacao;

import java.io.IOException;

//Valor médio das transações por ano somente no Brasil.
public class ValorMedioTransacaoAnoBrasil5 {

    public static void main(String[] args) throws Exception {
        BasicConfigurator.configure();

        Configuration c = new Configuration();
        String[] files = new GenericOptionsParser(c, args).getRemainingArgs();

        Path input = new Path(files[0]);
        Path output = new Path(files[1]);
        FileSystem fs = FileSystem.get(c);
        if (fs.exists(output)) {
            fs.delete(output, true);
        }

        Job j = Job.getInstance(c, "ValorMedioTransacaoAnoBrasil");

        j.setJarByClass(TransacaoFlow4.class);
        j.setMapperClass(MapValorMedioTransacao.class);
        j.setCombinerClass(CombinerValorMedioTransacao.class);
        j.setReducerClass(ReduceValorMedioTransacao.class);

        j.setMapOutputKeyClass(Text.class);
        j.setMapOutputValueClass(MediaTransacao.class);

        j.setOutputKeyClass(Text.class);
        j.setOutputValueClass(IntWritable.class);

        FileInputFormat.addInputPath(j, input);
        FileOutputFormat.setOutputPath(j, output);

        System.exit(j.waitForCompletion(true) ? 0 : 1);

    }

    public static class MapValorMedioTransacao extends Mapper<Object, Text, Text, MediaTransacao> {
        public void map(Object key, Text value, Context con) throws IOException, InterruptedException {
            String linha = value.toString();
            String[] tabela = linha.split(";");
            if (tabela[0].equals("Brazil")) {
                String ano = tabela[1];
                try {
                    float valor = Float.parseFloat(tabela[2]);
                    con.write(new Text(ano), new MediaTransacao(valor, 1));
                } catch (NumberFormatException e) {
                    System.err.println("Formato de número inválido: " + tabela[2]);
                }
            }
        }
    }

    public static class CombinerValorMedioTransacao extends Reducer<Text, MediaTransacao, Text, MediaTransacao> {
        public void reduce(Text key, Iterable<MediaTransacao> values, Context con) throws IOException, InterruptedException {
            float soma = 0;
            int contagem = 0;

            for (MediaTransacao val : values) {
                soma += val.getSum();
                contagem += val.getCount();
            }

            con.write(key, new MediaTransacao(soma, contagem));
        }
    }

    public static class ReduceValorMedioTransacao extends Reducer<Text, MediaTransacao, Text, Text> {
        public void reduce(Text key, Iterable<MediaTransacao> values, Context con) throws IOException, InterruptedException {
            float soma = 0;
            int contagem = 0;

            for (MediaTransacao val : values) {
                soma += val.getSum();
                contagem += val.getCount();
            }

            float media = soma / contagem;
            con.write(key, new Text(String.format("%.2f", media)));
        }
    }
}
