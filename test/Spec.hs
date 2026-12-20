{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE ImportQualifiedPost #-}
{-# LANGUAGE MultiParamTypeClasses #-}
{-# LANGUAGE TypeApplications #-}

-- |
-- Tests of "Database.RocksDB.Query" against a real RocksDB, in temporary
-- directories.
--
-- The first group pins down what each function returns, on a handful of
-- records. The second is about how a prefix is read: in chunks, from one
-- call into RocksDB for many entries. Chunks must not show in the results,
-- so those tests use lists longer than any chunk and lists that end exactly
-- where a chunk does; where a chunk ends for its limit of bytes is a test of
-- rocksdb-haskell-jprupp, and the loop here does not ask why. The suite runs
-- with a stack of 1 MiB at most, so that a query whose stack grows with its
-- result fails on the long lists.
module Main (main) where

import Conduit
import Control.Exception (evaluate)
import Control.Monad
import Data.ByteString (ByteString)
import Data.ByteString qualified as B
import Data.Default
import Data.Persist as P
import Data.Word
import Database.RocksDB as R
import Database.RocksDB.Query
import System.IO.Temp
import Test.Hspec

newtype KeyOne = KeyOne Word32 deriving (Show, Eq)

data KeyTwo
  = KeyTwo
      Word32
      Word32
  | KeyTwoBase Word32
  deriving (Show, Eq)

-- | Keys of the tests of chunks: a group, and a number within it. They sort
-- after every 'KeyTwo'.
data KeyRun
  = KeyRun Word32 Word32
  | KeyRunBase Word32
  deriving (Show, Eq)

instance KeyValue KeyTwo String

instance KeyValue KeyOne String

instance KeyValue KeyRun ByteString

-- | Read the tag byte of a key type.
tagged :: Word8 -> Get ()
tagged expected = do
  tag <- P.get
  when (tag /= expected) (fail "the tag of another key type")

instance Persist KeyOne where
  put (KeyOne x) = do
    P.put (0x01 :: Word8)
    putBE x
  get = do
    tagged 0x01
    KeyOne <$> getBE

instance Persist KeyTwo where
  put k = do
    P.put (0x02 :: Word8)
    case k of
      KeyTwoBase x -> putBE x
      KeyTwo x y -> putBE x >> putBE y
  get = tagged 0x02 >> KeyTwo <$> getBE <*> getBE

instance Persist KeyRun where
  put k = do
    P.put (0x03 :: Word8)
    case k of
      KeyRunBase g -> putBE g
      KeyRun g n -> putBE g >> putBE n
  get = do
    tagged 0x03
    KeyRun <$> getBE <*> getBE

main :: IO ()
main = hspec $ do
  around withRecords recordSpec
  around withEmpty chunkSpec

-- | A new database in a temporary directory, with a second column family.
withEmpty :: (DB -> IO a) -> IO a
withEmpty f =
  withSystemTempDirectory "rocksdb-query-test-" $ \d ->
    withDBCF d cfg [("other", cfg)] f
  where
    cfg = def {createIfMissing = True, createMissingColumnFamilies = True}

-- | A new database with the records of 'insertTestRecords'.
withRecords :: (DB -> IO a) -> IO a
withRecords f = withEmpty $ \db -> insertTestRecords db >> f db

-- | The second column family of the test database.
other :: DB -> ColumnFamily
other db = case columnFamilies db of
  cf : _ -> cf
  [] -> error "the test database has no column family"

insertTestRecords :: DB -> IO ()
insertTestRecords db = do
  insert db (KeyOne 1) "Hello World!"
  insert db (KeyOne 2) "Hello World Again!"
  insert db (KeyTwo 1 1) "Hello First World!"
  insert db (KeyTwo 1 2) "Hello First World Again!"
  insert db (KeyTwo 2 1) "Hello Second World!"
  insert db (KeyTwo 2 2) "Hello Second World Again!"

recordSpec :: SpecWith DB
recordSpec =
  describe "database" $ do
    it "reads a record" $ \db -> do
      r <- retrieve db (KeyTwo 1 2)
      r `shouldBe` Just "Hello First World Again!"
    it "reads a list from a key on" $ \db -> do
      let ex = (KeyTwo 2 2, "Hello Second World Again!")
      rs <-
        matchingSkipAsList
          db
          (KeyTwoBase 2)
          (KeyTwo 2 2)
      rs `shouldBe` [ex]
    it "writes keys and values as the Persist instances say, byte for byte" $ \db -> do
      insert db (KeyTwo 1 258) "x"
      R.get db (B.pack [0x02, 0, 0, 0, 1, 0, 0, 1, 2]) `shouldReturn` Just (encode ("x" :: String))
      insert db (KeyOne 0x01020304) "y"
      R.get db (B.pack [0x01, 1, 2, 3, 4]) `shouldReturn` Just (encode ("y" :: String))
    it "reads the first record from a key on" $ \db -> do
      r <- firstMatchingSkip db (KeyTwoBase 1) (KeyTwo 1 2)
      r `shouldBe` Just (KeyTwo 1 2, "Hello First World Again!")
      -- past the last key of the prefix, and of the database
      r' <- firstMatchingSkip db (KeyTwoBase 1) (KeyTwo 1 3)
      r' `shouldBe` nothing
      r'' <- firstMatchingSkip db (KeyTwoBase 2) (KeyTwo 2 3)
      r'' `shouldBe` nothing

-- | No record under a 'KeyTwo', for where nothing else says the type of the
-- value that was not found.
nothing :: Maybe (KeyTwo, String)
nothing = Nothing

-- | The value of an entry of a run: short, and different for every key.
runValue :: Word32 -> Word32 -> ByteString
runValue g n = encode (g * 1000003 + n)

-- | The entries of a run of so many keys in a group, in order. The test of
-- an empty run comes first: @count - 1@ of a count of zero is the largest
-- 'Word32', four billion numbers to go through.
run :: Word32 -> Word32 -> [(KeyRun, ByteString)]
run g count = [(KeyRun g n, runValue g n) | count > 0, n <- [0 .. count - 1]]

-- | Write a run to a column family, or to the default one.
insertRun :: DB -> Maybe ColumnFamily -> Word32 -> Word32 -> IO ()
insertRun db mcf g count = mapM_ (writeBatch db) (pieces (map op (run g count)))
  where
    op (k, v) = maybe (insertOp k v) (\cf -> insertOpCF cf k v) mcf
    pieces [] = []
    pieces ops = let (a, b) = splitAt 1000 ops in a : pieces b

-- | Every way of reading a whole prefix, which all have to agree.
everyWay :: DB -> KeyRun -> IO [[(KeyRun, ByteString)]]
everyWay db base =
  sequence
    [ matchingAsList db base,
      withIter db $ \iter -> runConduit $ matching iter base .| sinkList
    ]

chunkSpec :: SpecWith DB
chunkSpec =
  describe "prefixes read in chunks" $ do
    it "reads a list of a hundred thousand records" $ \db -> do
      insertRun db Nothing 1 100000
      insertRun db Nothing 2 10
      rs <- matchingAsList db (KeyRunBase 1)
      length rs `shouldBe` 100000
      rs `shouldBe` run 1 100000
    it "streams a hundred thousand records" $ \db -> do
      insertRun db Nothing 1 100000
      insertRun db Nothing 2 10
      withIter db $ \iter -> do
        rs <- runConduit $ matching iter (KeyRunBase 1) .| sinkList
        rs `shouldBe` run 1 100000
        n <- runConduit $ stream iter (KeyRunBase 1) .| lengthC
        n `shouldBe` (100000 :: Int)
    it "reads lists of several chunks from a key on, in a column family" $ \db -> do
      -- the length of a list is for the tests above: here the column family
      -- and the key a list starts from, over more than one chunk
      insertRun db (Just (other db)) 1 600
      insertRun db (Just (other db)) 2 10
      rs <- matchingSkipAsListCF db (other db) (KeyRunBase 1) (KeyRun 1 123)
      rs `shouldBe` drop 123 (run 1 600)
      rs' <- matchingAsListCF db (other db) (KeyRunBase 1)
      rs' `shouldBe` run 1 600
      rs'' <- withIterCF db (other db) $ \iter ->
        runConduit $ matchingSkip iter (KeyRunBase 1) (KeyRun 1 7) .| sinkList
      rs'' `shouldBe` drop 7 (run 1 600)
      list db (KeyRunBase 1) `shouldReturn` []
    it "ends a list where its prefix ends, wherever the chunks end" $ \db -> do
      -- Lists read 256 entries at a time, and conduits 16, then 64, then
      -- 256: each group has a number of keys at, just below or just above
      -- where one of those chunks ends, and the next group follows at once.
      let counts = [0, 1, 15, 16, 17, 79, 80, 81, 255, 256, 257, 335, 336, 337, 511, 512, 513, 592, 1024]
          groups = zip [10 ..] counts
      forM_ groups $ \(g, count) -> insertRun db Nothing g count
      forM_ groups $ \(g, count) -> do
        results <- everyWay db (KeyRunBase g)
        forM_ results (`shouldBe` run g count)
        first <- firstMatching db (KeyRunBase g)
        first `shouldBe` (if count == 0 then Nothing else Just (KeyRun g 0, runValue g 0))
    it "reads only a little ahead of a consumer that stops" $ \db -> do
      insertRun db Nothing 1 1000
      withIter db $ \iter -> do
        rs <- runConduit $ matching iter (KeyRunBase 1) .| takeC 3 .| sinkList
        rs `shouldBe` take 3 (run 1 1000)
        -- the first chunk is of 16 entries, and no other was read
        iterKey iter `shouldReturn` Just (encode (KeyRun 1 16))
        rs' <- runConduit $ matching iter (KeyRunBase 1) .| takeC 17 .| sinkList
        rs' `shouldBe` take 17 (run 1 1000)
        -- the second is of 64
        iterKey iter `shouldReturn` Just (encode (KeyRun 1 80))
    it "decodes an entry only when a consumer gets to it" $ \db -> do
      insertRun db Nothing 1 3
      -- a value that is not a ByteString: its length says more bytes than
      -- there are
      R.put db (encode (KeyRun 1 3)) (encode (9 :: Int) <> B.pack [1, 2, 3])
      withIter db $ \iter -> do
        rs <- runConduit $ matching iter (KeyRunBase 1) .| takeC 3 .| sinkList
        rs `shouldBe` run 1 3
        runConduit (stream iter (KeyRunBase 1) .| sinkList) `shouldThrow` anyErrorCall
      list db (KeyRunBase 1) `shouldThrow` anyErrorCall
      firstMatching db (KeyRunBase 1) `shouldReturn` Just (KeyRun 1 0, runValue 1 0)
      firstFrom db (KeyRunBase 1) (KeyRun 1 3) `shouldThrow` anyErrorCall
    it "returns a list that does not need the iterator any more" $ \db -> do
      insertRun db Nothing 1 1000
      rs <- matchingAsList db (KeyRunBase 1)
      -- the database changes before the list is looked at
      forM_ (run 1 1000) $ \(k, _) -> R.delete db (encode k)
      n <- evaluate (length rs)
      n `shouldBe` 1000
      rs `shouldBe` run 1 1000
  where
    -- the queries at the types of a run, for where nothing else says them
    list :: DB -> KeyRun -> IO [(KeyRun, ByteString)]
    list = matchingAsList
    stream :: Iterator -> KeyRun -> ConduitT () (KeyRun, ByteString) IO ()
    stream = matching
    firstFrom :: DB -> KeyRun -> KeyRun -> IO (Maybe (KeyRun, ByteString))
    firstFrom = firstMatchingSkip
