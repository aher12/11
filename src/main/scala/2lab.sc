import scala.concurrent.duration._
import scala.concurrent.{Await, Future, ExecutionContext}
import scala.util.{Try, Success, Failure}

implicit val ec: ExecutionContext = ExecutionContext.global
// Функция нормализации
def normalize(data: Seq[Double], threadsNumber: Int): Seq[Double] = {
  // Валидация
  require(threadsNumber > 0, s"Количество потоков должно быть положительным, получено: $threadsNumber")
  require(data != null, "Данные не могут быть null")

  if (data.isEmpty) return Seq.empty[Double]

  // min/max
  val chunkSize = math.max(1, data.length / threadsNumber)
  val chunks = data.grouped(chunkSize).toVector

  val minMaxFutures = chunks.map { chunk =>
    Future {
      if (chunk.nonEmpty) (chunk.min, chunk.max)
      else (Double.MaxValue, Double.MinValue)
    }
  }

  val partialResults = Await.result(Future.sequence(minMaxFutures), 10.seconds)

  // Агрегация результатов в основном потоке
  val globalMin = partialResults.map(_._1).min
  val globalMax = partialResults.map(_._2).max

  val range = globalMax - globalMin
  if (range == 0) return Seq.fill(data.length)(0.0)

  // Параллельная нормализация
  val normalizedFutures = chunks.map { chunk =>
    Future {
      chunk.map(value => (value - globalMin) / range)
    }
  }

  val normalizedChunks = Await.result(Future.sequence(normalizedFutures), 10.seconds)
  normalizedChunks.flatten
}

// Вспомогательная функция для красивого вывода
def displayResults(original: Seq[Double], normalized: Seq[Double]): String = {
  val pairs = original.zip(normalized).map { case (orig, norm) =>
    f"$orig%.1f -> $norm%.2f"
  }
  s"Нормализация:\n${pairs.mkString(" | ")}"
}
val testData1 = Seq(1.0, 2.0, 3.0, 4.0, 5.0)
val normalized1 = normalize(testData1, 2)
println(displayResults(testData1, normalized1))
println(s"Min: ${normalized1.min}%.2f, Max: ${normalized1.max}%.2f")
println()